use crossbeam_channel::{Receiver, Sender};
use tokio_uring::net::{TcpListener, TcpStream};

use crate::{
    nwlib::{reqres, resp, socket},
    shardrtlib::{
        mesh::{ShardEndpoints, ShardMessage},
        shard::{build_shard_config, current_core_id, current_shard_id},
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

    pub fn start<F>(self, body: F)
    where
        F: AsyncFn(Vec<u8>, Arc<Vec<Sender<ShardMessage>>>) + Send + Sync + 'static,
    {
        let body = Arc::new(body);
        let handles: Vec<std::thread::JoinHandle<()>> = build_shard_config(self.shard_count)
            .spawn_shards(move |endpoints| {
                let config = self.clone();
                let body = body.clone();
                shard_main(endpoints, config, body);
            });
        for handle in handles {
            handle.join().unwrap();
        }
    }
}

fn shard_main<F>(endpoints: ShardEndpoints, config: UringConfig, body: Arc<F>)
where
    F: AsyncFn(Vec<u8>, Arc<Vec<Sender<ShardMessage>>>) + Send + Sync + 'static,
{
    println!("Shard is running");
    println!("shard={} core={}", current_shard_id(), current_core_id());

    let ip_addr = config.ip_addr;
    let port = config.port;
    let ShardEndpoints {
        shard_id,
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
            tokio_uring::spawn(mesh_receive_loop(inbound));
            accept_loop(listener, outbound_ep, body).await;
        }
    })
}

async fn mesh_receive_loop(inbound: Receiver<ShardMessage>) {}
async fn accept_loop<F>(
    listener: TcpListener,
    outbound_ep: Arc<Vec<Sender<ShardMessage>>>,
    body: Arc<F>,
) where
    F: AsyncFn(Vec<u8>, Arc<Vec<Sender<ShardMessage>>>) + Send + Sync + 'static,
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
    F: AsyncFn(Vec<u8>, Arc<Vec<Sender<ShardMessage>>>) + Send + Sync + 'static,
{
    loop {
        let buf = vec![0; 1024];
        let (res, buf) = stream.read(buf).await;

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
        body(buf, outbound_ep.clone());
    }
}
