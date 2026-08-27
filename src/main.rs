use std::sync::Arc;

use shard_rt::cachelib::command::{Command, CommandError, Ownership};
use shard_rt::cachelib::commands::commandexec::trigger_command;
use shard_rt::nwlib::reqres;
use shard_rt::nwlib::uring::UringConfig;
use shard_rt::shardrtlib::mesh::ShardMessage;
use shard_rt::shardrtlib::shard::{
    current_outbound, current_pending_request, current_shard_id, next_request_id,
};
use tokio::sync::{mpsc::Sender, oneshot};

fn main() {
    let server = UringConfig::new(8, "127.0.0.1".into(), 4444);
    server.start(handle_request, inbound_body);
}

async fn handle_request(buf: &[u8]) -> Result<String, CommandError> {
    let Some(commands) = reqres::recv(&buf) else {
        eprintln!("malformed request, dropping and continuing");
        return Err(CommandError::MalformedFrame);
    };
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

async fn send_to_owner(target_shard_id: usize, command: Command) -> String {
    let request_id = next_request_id();
    let (reply_tx, reply_rx) = oneshot::channel::<String>();
    current_pending_request().insert(request_id, reply_tx);
    // println!(
    //     "Sending to shard : {} from shard : {}",
    //     target_shard_id,
    //     current_shard_id()
    // );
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
        return "-ERR failed to reach owning shard\r\n".to_string();
    }

    match reply_rx.await {
        Ok(result) => {
            // println!("Received response ");
            result
        }
        Err(_) => "-ERR mesh reply channel dropped\r\n".to_string(),
    }
}
