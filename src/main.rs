use std::ptr::read;
use std::sync::Arc;

use crossbeam_channel::Sender;
use shard_rt::cachelib::command::{self, Command, CommandError, Ownership, validate_command_ownership};
use shard_rt::nwlib::reqres;
use shard_rt::nwlib::uring::UringConfig;
use shard_rt::shardrtlib::mesh::{ShardEndpoints, ShardMessage};
use shard_rt::shardrtlib::shard::{self, current_core_id, current_shard_id};

fn main() {
    let server = UringConfig::new(8, "127.0.0.1".into(), 4444);
    server.start(|buf, outbound_ep| async {
        handle_request(buf, outbound_ep).await;
    });
}

async fn handle_request(buf: Vec<u8>, outbound_ep: Arc<Vec<Sender<ShardMessage>>>) {
    if let !Some(commands) = reqres::recv(buf) {
        eprintln!("malformed request, dropping and continuing");
    }
    println!("{commands:?}");
    let result: Result<Command, CommandError> = Command::parse(commands);
    match result {
        Ok(command) => {
           match command.ownership {
            Ownership::Local => {
                execute_command(command);
            }
            Ownership::Remote { owner_shard } => {
                send_to_owner(shard_id, outbound_ep, command);
            }
           }
        }
        Err(error) => {
            reqres::send_error(error, stream);
        }
    }
}

fn execute_command(command: Command) {
    
}

fn send_to_owner(
    target_shard_id: usize,
    outbound_ep: Arc<Vec<Sender<ShardMessage>>>,
    command: Command,
) {
    let result = outbound_ep.send(
        target_shard_id,
        ShardMessage::Request {
            from_shard: current_shard_id(),
            request_id: 2323232,
            command: command,
        },
    );

    match result {
        Ok(_) => {}
        Err(error) => {
            eprintln!("Error while sending cross shard message: {}", error);
        }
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
