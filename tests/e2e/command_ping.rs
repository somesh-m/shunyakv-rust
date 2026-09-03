#[path = "../common/mod.rs"]
mod common;

use std::{
    sync::{Arc, Barrier},
    thread,
};

use common::{connect, start_cache_server};
use redis::Commands;

#[test]
fn ping_base_case() {
    let host = "127.0.0.1";
    let port = 4450;
    let server_process = start_cache_server(host, port, 4, 0);
    let _process_guard = scopeguard::guard(server_process, |mut child| {
        let _ = child.kill();
        let _ = child.wait();
    });
    let mut connection = connect(host, port);

    let res: String = connection.ping().unwrap();
    assert!(res.eq_ignore_ascii_case("pong"));
}

#[test]
fn ping_parallel() {
    let host = "127.0.0.1";
    let port = 4451;
    let worker_count = 10;
    let pings_per_worker = 100;
    let server_process = start_cache_server(host, port, 4, 0);
    let _process_guard = scopeguard::guard(server_process, |mut child| {
        let _ = child.kill();
        let _ = child.wait();
    });

    let connections: Vec<_> = (0..worker_count).map(|_| connect(host, port)).collect();
    let barrier = Arc::new(Barrier::new(worker_count));
    let handles: Vec<_> = connections
        .into_iter()
        .map(|mut connection| {
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                barrier.wait(); //This will wait till all the threads have spawned
                for _ in 0..pings_per_worker {
                    let response: String = connection.ping().unwrap();
                    assert!(response.eq_ignore_ascii_case("pong"));
                }
            })
        })
        .collect();

    for handle in handles {
        handle.join().expect("PING worker panicked");
    }
}
