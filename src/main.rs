use std::sync::Arc;

use shard_rt::cachelib::command::{Command, CommandError, Ownership};
use shard_rt::cachelib::commands::commandexec::trigger_command;
use shard_rt::nwlib::reqres;
use shard_rt::nwlib::uring::UringConfig;
use shard_rt::shardrtlib::mesh::ShardMessage;
use shard_rt::shardrtlib::shard::{current_pending_request, current_shard_id, next_request_id};
use tokio::sync::{mpsc::Sender, oneshot};

fn main() {
    let server = UringConfig::new(8, "127.0.0.1".into(), 4444);
    server.start(handle_request, inbound_body);
}

async fn handle_request(
    buf: &[u8],
    outbound_ep: Arc<Vec<Sender<ShardMessage>>>,
) -> Result<String, CommandError> {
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
                return Ok(send_to_owner(*owner_shard, outbound_ep, command).await);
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

async fn send_to_owner(
    target_shard_id: usize,
    outbound_ep: Arc<Vec<Sender<ShardMessage>>>,
    command: Command,
) -> String {
    let request_id = next_request_id();
    let (reply_tx, reply_rx) = oneshot::channel::<String>();
    current_pending_request().insert(request_id, reply_tx);
    // println!(
    //     "Sending to shard : {} from shard : {}",
    //     target_shard_id,
    //     current_shard_id()
    // );
    let send_result = outbound_ep[target_shard_id]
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

// fn main() {
//     let handles = build_shard_config(8).spawn_shards(|endpoints| {
//         println!("Shard is running");
//         println!("shard={} core={}", current_shard_id(), current_core_id());

//         if current_shard_id() == 0 {
//             assert!(
//                 endpoints
//                     .send(
//                         2,
//                         ShardMessage::Request {
//                             from_shard: current_shard_id(),
//                             request_id: 3343434,
//                             key: "name".into(),
//                             op: "get".into(),
//                         }
//                     )
//                     .is_ok()
//             );

//             match endpoints.recv().expect("shard 0 failed to receive reply") {
//                 ShardMessage::Reply { request_id, result } => {
//                     assert_eq!(request_id, 3343434);
//                     assert_eq!(result, "ok");
//                     println!("cross-shard request/reply succeeded");
//                 }
//                 ShardMessage::Request { .. } => panic!("shard 0 received an unexpected request"),
//             }
//         } else if current_shard_id() == 2 {
//             match endpoints.recv().expect("shard 2 failed to receive request") {
//                 ShardMessage::Request {
//                     from_shard,
//                     request_id,
//                     key,
//                     op,
//                 } => {
//                     assert_eq!(key, "name");
//                     assert_eq!(op, "get");
//                     assert!(
//                         endpoints
//                             .send(
//                                 from_shard,
//                                 ShardMessage::Reply {
//                                     request_id,
//                                     result: "ok".into(),
//                                 }
//                             )
//                             .is_ok()
//                     );
//                 }
//                 ShardMessage::Reply { .. } => panic!("shard 2 received an unexpected reply"),
//             }
//         }
//     });

//     for handle in handles {
//         handle.join().unwrap();
//     }
// }
