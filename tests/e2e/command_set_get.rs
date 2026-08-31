#[path = "../common/mod.rs"]
mod common;

use std::{
    sync::{Arc, Barrier},
    thread,
};

use common::{connect, start_cache_server};
use redis::Commands;

#[test]
fn set_get_base_case() {
    let host = "127.0.0.1";
    let port = 4440;
    let server_process = start_cache_server(host, port, 4, 0);
    let _process_guard = scopeguard::guard(server_process, |mut child| {
        let _ = child.kill();
        let _ = child.wait();
    });
    let mut connection = connect(host, port);

    let res: String = connection.set("name", "test").unwrap();
    assert_eq!(res, "Ok");
    let value: String = connection.get("name").unwrap();
    assert_eq!(value, "test");
}

#[test]
fn parallel_set() {
    let host = "127.0.0.1";
    let port = 4441;
    let worker_count = 10;
    let commands_per_worker = 100;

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
                barrier.wait();
                for i in 0..commands_per_worker {
                    let response: String = connection
                        .set(format!("key_{i}"), format!("value_{i}"))
                        .unwrap();
                    assert_eq!(response, "Ok");
                }
            })
        })
        .collect();

    for handle in handles {
        handle.join().expect("SET worker panicked");
    }
}

#[test]
fn parallel_get() {
    let host = "127.0.0.1";
    let port = 4442;
    let read_worker_count = 10;
    let commands_per_worker = 100;

    let server_process = start_cache_server(host, port, 4, 0);
    let _process_guard = scopeguard::guard(server_process, |mut child| {
        let _ = child.kill();
        let _ = child.wait();
    });

    let mut write_connection = connect(host, port);
    let res: String = write_connection.set("name", "test").unwrap();
    assert_eq!(res, "Ok");

    let read_connections: Vec<_> = (0..read_worker_count)
        .map(|_| connect(host, port))
        .collect();

    let barrier = Arc::new(Barrier::new(read_worker_count));

    let handles: Vec<_> = read_connections
        .into_iter()
        .map(|mut connection| {
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                barrier.wait();
                for _ in 0..commands_per_worker {
                    let response: String = connection.get("name").unwrap();
                    assert_eq!(response, "test");
                }
            })
        })
        .collect();

    for handle in handles {
        handle.join().expect("GET threads panicked");
    }
}
