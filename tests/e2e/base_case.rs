use redis::{Commands, Connection};
use std::{
    process::{Child, Command, Stdio},
    thread,
    time::Duration,
};

fn start_cache_server() -> Child {
    Command::new(env!("CARGO_BIN_EXE_shard-rt"))
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("failed to start server")
}

fn connect() -> Connection {
    let client =
        redis::Client::open("redis://127.0.0.1:4444/").expect("failed to create Redis client");

    for _ in 0..50 {
        if let Ok(connection) = client.get_connection_with_timeout(Duration::from_secs(1)) {
            return connection;
        }
        thread::sleep(Duration::from_millis(100));
    }

    panic!("server did not start listening on port 4444");
}

#[test]
fn set_then_get_returns_the_value() {
    let server_process = start_cache_server();
    let _process_guard = scopeguard::guard(server_process, |mut child| {
        let _ = child.kill();
        let _ = child.wait();
    });
    let mut connection = connect();
    println!("Got connection");

    let res: String = connection.set("name", "somesh").unwrap();
    assert_eq!(res, "Ok");
    let value: String = connection.get("name").unwrap();
    assert_eq!(value, "somesh");
}
