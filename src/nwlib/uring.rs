use redis_protocol::resp2::types::OwnedFrame;
use tokio::sync::mpsc::{Receiver, Sender};
use tokio_uring::net::{TcpListener, TcpStream};

use crate::{
    cachelib::command::{Command, CommandError},
    nwlib::{reqres, resp::encode_frame, socket},
    shardrtlib::{
        mesh::{ShardEndpoints, ShardMessage},
        shard::{build_shard_config, current_core_id, current_pending_request, current_shard_id},
    },
};
use std::sync::Arc;

#[derive(Clone)]
pub struct UringConfig {
    shard_count: usize,
    ip_addr: String,
    port: u16,
}

impl UringConfig {
    pub fn new(shard_count: usize, ip_addr: String, port: u16) -> Self {
        UringConfig {
            shard_count,
            ip_addr,
            port,
        }
    }

    pub fn start<F, G>(self, body: F, inbound_body: G)
    where
        F: AsyncFn(&[u8], Arc<Vec<Sender<ShardMessage>>>) -> Result<String, CommandError>
            + Send
            + Sync
            + 'static,
        G: AsyncFn(Command) -> Result<String, CommandError> + Send + Sync + 'static,
    {
        let body = Arc::new(body);
        let inbound_body = Arc::new(inbound_body);
        let handles: Vec<std::thread::JoinHandle<()>> = build_shard_config(self.shard_count)
            .spawn_shards(move |endpoints| {
                let config = self.clone();
                let body = body.clone();
                let inbound_body = inbound_body.clone();
                shard_main(endpoints, config, body, inbound_body);
            });
        for handle in handles {
            handle.join().unwrap();
        }
    }
}

fn shard_main<F, G>(
    endpoints: ShardEndpoints,
    config: UringConfig,
    body: Arc<F>,
    inbound_body: Arc<G>,
) where
    F: AsyncFn(&[u8], Arc<Vec<Sender<ShardMessage>>>) -> Result<String, CommandError>
        + Send
        + Sync
        + 'static,
    G: AsyncFn(Command) -> Result<String, CommandError> + Send + Sync + 'static,
{
    println!("Shard is running");
    println!("shard={} core={}", current_shard_id(), current_core_id());

    let ip_addr = config.ip_addr;
    let port = config.port;
    let ShardEndpoints {
        shard_id: _,
        inbound,
        outbound,
    } = endpoints;
    let outbound_ep = Arc::new(outbound);
    // let endpoints = Arc::new(endpoints);
    tokio_uring::start(async move {
        if let Some(listener) = socket::build_reuseport_listener(ip_addr.clone(), port) {
            let listener = tokio_uring::net::TcpListener::from_std(listener);
            println!(
                "Server listening on IP: {} PORT: {} Shard Id: {} Core Id: {}",
                ip_addr,
                port,
                current_shard_id(),
                current_core_id()
            );
            tokio_uring::spawn(mesh_receive_loop(
                inbound,
                outbound_ep.clone(),
                inbound_body,
            ));
            accept_loop(listener, outbound_ep, body).await;
        }
    })
}

async fn mesh_receive_loop<G>(
    mut inbound: Receiver<ShardMessage>,
    outbound: Arc<Vec<Sender<ShardMessage>>>,
    inbound_body: Arc<G>,
) where
    G: AsyncFn(Command) -> Result<String, CommandError> + Send + Sync + 'static,
{
    while let Some(msg) = inbound.recv().await {
        match msg {
            ShardMessage::Request {
                from_shard,
                request_id,
                command,
            } => {
                // this shard owns the key, so safely execute this command
                let result: Result<String, CommandError> = inbound_body(command).await;
                let reply_bytes = match result {
                    Ok(reply) => reply,
                    Err(e) => e.to_resp_error().to_string(),
                };

                let reply_send = outbound[from_shard]
                    .send(ShardMessage::Reply {
                        request_id,
                        result: reply_bytes,
                    })
                    .await;

                if let Err(e) = reply_send {
                    eprintln!("failed to send reply back to shard {from_shard}: {e}");
                }
            }
            ShardMessage::Reply { request_id, result } => {
                match current_pending_request().take(request_id) {
                    Some(reply_tx) => {
                        let _ = reply_tx.send(result);
                        // Err here just means the waiting task already gave up
                        // (e.g. connection dropped) — nothing to do about that
                    }
                    None => {
                        eprintln!("received reply for unknown/expired request_id {request_id}");
                    }
                }
            }
        }
    }
}
async fn accept_loop<F>(
    listener: TcpListener,
    outbound_ep: Arc<Vec<Sender<ShardMessage>>>,
    body: Arc<F>,
) where
    F: AsyncFn(&[u8], Arc<Vec<Sender<ShardMessage>>>) -> Result<String, CommandError>
        + Send
        + Sync
        + 'static,
{
    loop {
        match listener.accept().await {
            Ok((stream, peer_addr)) => {
                println!(
                    "Accepted connection from: {}, shard id: {}, core id: {}",
                    peer_addr,
                    current_shard_id(),
                    current_core_id()
                );

                let body = body.clone();
                let outbound = outbound_ep.clone();
                tokio_uring::spawn(async move {
                    recv_packet(body, outbound, stream).await;
                });
            }
            Err(e) => {
                eprintln!("Failed to accept incoming connection: {e}");
            }
        }
    }
}

async fn recv_packet<F>(
    body: Arc<F>,
    outbound_ep: Arc<Vec<Sender<ShardMessage>>>,
    stream: TcpStream,
) where
    F: AsyncFn(&[u8], Arc<Vec<Sender<ShardMessage>>>) -> Result<String, CommandError>
        + Send
        + Sync
        + 'static,
{
    let mut buf = vec![0; 1024];
    loop {
        let (res, returned_buf) = stream.read(buf).await;
        buf = returned_buf;
        let n = match res {
            Ok(0) => {
                println!("connection closed by peer");
                break;
            }
            Ok(n) => n,
            Err(e) => {
                eprintln!("read error: {e}");
                break;
            }
        };
        // buf.truncate(n);
        let response = body(&buf[..n], outbound_ep.clone()).await;
        match response {
            Ok(message) => {
                let Ok(encoded) = encode_frame(&OwnedFrame::BulkString(message.into_bytes()))
                else {
                    return;
                };

                let _ = stream.write_all(encoded).await;
            }

            Err(error) => {
                let err_message = error.to_resp_error().to_string();

                let Ok(encoded) = encode_frame(&OwnedFrame::Error(err_message)) else {
                    return;
                };

                let _ = stream.write_all(encoded).await;
            }
        }
    }
}
