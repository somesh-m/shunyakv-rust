use std::time::Instant;

use tokio::sync::oneshot;

use crate::{
    cachelib::command::Command,
    shardrtlib::{
        mesh::ShardMessage,
        shard::{
            current_outbound, current_pending_request, current_shard_id, next_request_id,
            record_forwarded_count, record_forwarded_delay, shard_count,
        },
    },
};

pub async fn send_to_all(command: Command) -> String {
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

pub async fn send_to_owner(target_shard_id: usize, command: Command) -> String {
    let start = Instant::now();
    let reply = receive_reply(send_to_shard(target_shard_id, command).await).await;
    record_forwarded_delay(start.elapsed().as_secs_f64());
    record_forwarded_count();
    reply
}

pub async fn send_to_shard(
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

pub async fn receive_reply(reply: Result<oneshot::Receiver<String>, String>) -> String {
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
