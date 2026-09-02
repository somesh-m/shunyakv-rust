use shard_rt::cachelib::command::{Command, CommandError, Ownership};
use shard_rt::cachelib::commands::commandexec::trigger_command;
use shard_rt::cluster::clusterserver::admin_listen;
use shard_rt::cmdline::{Config, SYSTEM_CONFIG};
use shard_rt::nwlib::uring::UringConfig;
use shard_rt::shardrtlib::mesh::ShardMessage;
use shard_rt::shardrtlib::shard::{
    current_outbound, current_pending_request, current_shard_id, next_request_id,
    record_forwarded_count, record_forwarded_delay, shard_count,
};
use std::time::Instant;
use tokio::sync::oneshot;

fn main() {
    let config: Config = Config::parse();
    SYSTEM_CONFIG
        .set(config)
        .expect("Failed to store global config");
    let _admin_server = std::thread::spawn(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("Failed to create admin server runtime")
            .block_on(async {
                if let Err(error) = admin_listen().await {
                    eprintln!("Admin server failed: {error}");
                }
            });
    });
    let server = UringConfig::new();
    server.start(handle_request, inbound_body);
}

async fn handle_request(commands: Vec<String>) -> Result<String, CommandError> {
    // println!("{commands:?}");
    let result: Result<Command, CommandError> = Command::parse(commands);
    match result {
        Ok(command) => match &command.ownership {
            Ownership::Local => {
                return execute_command(command);
            }
            Ownership::Remote { owner_shard } => {
                return Ok(send_to_owner(*owner_shard, command).await);
            }
            Ownership::Scatter => {
                // This is scatter gather request
                return Ok(send_to_all(command).await);
            }
        },
        Err(error) => {
            return Err(error);
        }
    }
}

fn execute_command(command: Command) -> Result<String, CommandError> {
    trigger_command(command)
}

async fn inbound_body(cmd: Command) -> Result<String, CommandError> {
    trigger_command(cmd)
}

async fn send_to_all(command: Command) -> String {
    let mut replies = Vec::with_capacity(shard_count());
    for target_shard_id in 0..shard_count() {
        replies.push(send_to_shard(target_shard_id, command.clone()).await);
    }

    let mut result = String::new();
    result.push_str("[");
    for reply in replies {
        result.push_str(&receive_reply(reply).await);
        result.push_str(",");
    }
    if result.ends_with(',') {
        result.pop();
    }
    result.push_str("]");
    result
}

async fn send_to_owner(target_shard_id: usize, command: Command) -> String {
    let start = Instant::now();
    let reply = receive_reply(send_to_shard(target_shard_id, command).await).await;
    record_forwarded_delay(start.elapsed().as_secs_f64());
    record_forwarded_count();
    reply
}

async fn send_to_shard(
    target_shard_id: usize,
    command: Command,
) -> Result<oneshot::Receiver<String>, String> {
    let request_id = next_request_id();
    let (reply_tx, reply_rx) = oneshot::channel::<String>();
    current_pending_request().insert(request_id, reply_tx);

    let outbound = current_outbound(target_shard_id);
    let send_result = outbound
        .send(ShardMessage::Request {
            from_shard: current_shard_id(),
            request_id,
            command,
        })
        .await;

    if let Err(e) = send_result {
        eprintln!("failed to forward request to shard {target_shard_id}: {e}");
        current_pending_request().take(request_id);
        return Err("-ERR failed to reach owning shard\r\n".to_string());
    }

    Ok(reply_rx)
}

async fn receive_reply(reply: Result<oneshot::Receiver<String>, String>) -> String {
    let reply_rx = match reply {
        Ok(reply_rx) => reply_rx,
        Err(error) => return error,
    };

    match reply_rx.await {
        Ok(result) => {
            // println!("Received response ");
            result
        }
        Err(_) => "-ERR mesh reply channel dropped\r\n".to_string(),
    }
}
