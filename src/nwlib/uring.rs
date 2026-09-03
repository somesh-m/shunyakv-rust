use log::info;
use redis_protocol::resp2::types::OwnedFrame;
use tokio::sync::mpsc::Receiver;
use tokio_uring::net::{TcpListener, TcpStream};

use crate::{
    cachelib::command::{Command, CommandError},
    configreader::SYSTEM_CONFIG,
    nwlib::{
        resp::{decode_command, encode_frame, frame_into_keywords},
        socket,
    },
    shardrtlib::{
        mesh::{ShardEndpoints, ShardMessage},
        shard::{
            build_shard_config, current_core_id, current_outbound, current_pending_request,
            current_shard_id,
        },
    },
};
use std::sync::Arc;

const READ_BUFFER_SIZE: usize = 1024;
const MAX_FRAME_SIZE: usize = 1024 * 1024;

#[derive(Clone)]
pub struct UringConfig {
    shard_count: usize,
    ip_addr: String,
    port: u16,
    max_memory: usize,
}

impl UringConfig {
    pub fn new() -> Self {
        let config = SYSTEM_CONFIG
            .get()
            .expect("system config must be initialized before UringConfig");
        UringConfig {
            shard_count: config.shard_count,
            ip_addr: config.host.to_string(),
            port: config.port,
            max_memory: config.max_memory,
        }
    }

    pub fn start<F, G>(self, body: F, inbound_body: G)
    where
        F: AsyncFn(Vec<String>) -> Result<String, CommandError> + Send + Sync + 'static,
        G: AsyncFn(Command) -> Result<String, CommandError> + Send + Sync + 'static,
    {
        let body = Arc::new(body);
        let inbound_body = Arc::new(inbound_body);
        let handles: Vec<std::thread::JoinHandle<()>> =
            build_shard_config(self.shard_count, self.max_memory).spawn_shards(move |endpoints| {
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
    F: AsyncFn(Vec<String>) -> Result<String, CommandError> + Send + Sync + 'static,
    G: AsyncFn(Command) -> Result<String, CommandError> + Send + Sync + 'static,
{
    info!("Shard is running");
    info!("shard={} core={}", current_shard_id(), current_core_id());

    let ip_addr = config.ip_addr;
    let port = config.port;
    let ShardEndpoints {
        shard_id: _,
        inbound,
        outbound: _,
    } = endpoints;
    tokio_uring::start(async move {
        if let Some(listener) = socket::build_reuseport_listener(ip_addr.clone(), port) {
            let listener = tokio_uring::net::TcpListener::from_std(listener);
            info!(
                "Server listening on IP: {} PORT: {} Shard Id: {} Core Id: {}",
                ip_addr,
                port,
                current_shard_id(),
                current_core_id()
            );
            tokio_uring::spawn(mesh_receive_loop(inbound, inbound_body));
            accept_loop(listener, body).await;
        }
    })
}

async fn mesh_receive_loop<G>(mut inbound: Receiver<ShardMessage>, inbound_body: Arc<G>)
where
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

                let outbound = current_outbound(from_shard);
                let reply_send = outbound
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

async fn accept_loop<F>(listener: TcpListener, body: Arc<F>)
where
    F: AsyncFn(Vec<String>) -> Result<String, CommandError> + Send + Sync + 'static,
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
                tokio_uring::spawn(async move {
                    recv_packet(body, stream).await;
                });
            }
            Err(e) => {
                eprintln!("Failed to accept incoming connection: {e}");
            }
        }
    }
}

async fn recv_packet<F>(body: Arc<F>, stream: TcpStream)
where
    F: AsyncFn(Vec<String>) -> Result<String, CommandError> + Send + Sync + 'static,
{
    let mut buf = vec![0; READ_BUFFER_SIZE];
    let mut pending = Vec::with_capacity(READ_BUFFER_SIZE);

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

        pending.extend_from_slice(&buf[..n]);
        let mut processed = 0;

        loop {
            let (frame, consumed) = match decode_command(&pending[processed..]) {
                Ok(Some((frame, consumed))) => {
                    if consumed > MAX_FRAME_SIZE {
                        write_resp_error(
                            &stream,
                            format!("ERR frame exceeds {MAX_FRAME_SIZE} byte limit"),
                        )
                        .await;
                        return;
                    }
                    (frame, consumed)
                }
                Ok(None) => {
                    if pending.len() - processed > MAX_FRAME_SIZE {
                        write_resp_error(
                            &stream,
                            format!("ERR frame exceeds {MAX_FRAME_SIZE} byte limit"),
                        )
                        .await;
                        return;
                    }
                    break;
                }
                Err(error) => {
                    eprintln!("malformed RESP frame: {error}");
                    write_resp_error(&stream, CommandError::MalformedFrame.to_resp_error()).await;
                    return;
                }
            };

            let response = body(frame_into_keywords(frame)).await;
            processed += consumed;

            let frame = match response {
                Ok(message) => OwnedFrame::BulkString(message.into_bytes()),
                Err(error) => OwnedFrame::Error(error.to_resp_error()),
            };
            let Ok(encoded) = encode_frame(&frame) else {
                return;
            };

            if stream.write_all(encoded).await.0.is_err() {
                return;
            }
        }

        if processed != 0 {
            pending.drain(..processed);
        }
    }
}

async fn write_resp_error(stream: &TcpStream, message: String) {
    if let Ok(encoded) = encode_frame(&OwnedFrame::Error(message)) {
        let _ = stream.write_all(encoded).await;
    }
}
