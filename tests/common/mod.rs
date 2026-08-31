use redis::Connection;
use std::{
    process::{Child, Command, Stdio},
    thread,
    time::Duration,
};
pub fn start_cache_server(host: &str, port: u16, shard_count: usize, key_count: usize) -> Child {
    let port = port.to_string();
    let shard_count = shard_count.to_string();
    let key_count = &key_count.to_string();

    Command::new(env!("CARGO_BIN_EXE_shard-rt"))
        .args([
            "--host",
            host,
            "--port",
            &port,
            "--shard-count",
            &shard_count,
            "--pershardkey",
            key_count,
        ])
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("failed to start server")
}

pub fn connect(host: &str, port: u16) -> Connection {
    let client = redis::Client::open(format!("redis://{host}:{port}/"))
        .expect("failed to create Redis client");

    for _ in 0..50 {
        if let Ok(connection) = client.get_connection_with_timeout(Duration::from_secs(1)) {
            return connection;
        }
        thread::sleep(Duration::from_millis(100));
    }

    panic!("server did not start listening on {host}:{port}");
}
