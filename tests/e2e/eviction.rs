#[path = "../common/mod.rs"]
mod common;

use std::{
    sync::{Arc, Barrier},
    thread,
};

use common::{connect, start_cache_server};
use redis::Commands;
use shard_rt::cachelib::{commands::shard, routing::shard_for_key};

#[test]
fn eviction_base_case() {
    let host = "127.0.0.1";
    let port = 4449;
    let server_process = start_cache_server(host, port, 1, 5);
    let _process_guard = scopeguard::guard(server_process, |mut child| {
        let _ = child.kill();
        let _ = child.wait();
    });
    let mut connection = connect(host, port);

    for i in 0..5 {
        let res: String = connection
            .set(format!("key_{i}"), format!("value_{i}"))
            .unwrap();
        assert_eq!(res, "Ok");
    }

    //Insert one more to trigger eviction
    let res: String = connection
        .set(format!("key_5"), format!("value_5"))
        .unwrap();
    assert_eq!(res, "Ok");

    //index 0 was the oldest and never visited, it should have been evicted
    let res: String = connection.get("key_0").unwrap();
    assert_eq!(res, "-1");

    //Make sure all other keys exist
    for i in 1..6 {
        let res: String = connection.get(format!("key_{i}")).unwrap();
        assert_eq!(res, format!("value_{i}"));
    }
}

// #[test]
// fn eviction_multi_shard_case() {
//     let host = "127.0.0.1";
//     let port = 4449;
//     let shard_count = 4;
//     let per_shard_key_count = 5;
//     let server_process = start_cache_server(host, port, shard_count, per_shard_key_count);
//     let _process_guard = scopeguard::guard(server_process, |mut child| {
//         let _ = child.kill();
//         let _ = child.wait();
//     });
//     let mut connection = connect(host, port);

//     //Find 5 keys for shard 0
//     let mut shard_0_keys: Vec<String> = Vec::with_capacity(per_shard_key_count);
//     let mut other_shard_keys: Vec<String> = Vec::new();
//     let mut index = 0;

//     while shard_0_keys.len() < 5 {
//         let mut key = format!("key_{index}");
//         if shard_for_key(&key, shard_count) == 0 {
//             shard_0_keys.push(key);
//         } else {
//             other_shard_keys.push(key);
//         }
//     }

// }
