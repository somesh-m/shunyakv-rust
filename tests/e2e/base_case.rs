#[path = "../common/mod.rs"]
mod common;

use common::{connect, start_cache_server};
use redis::Commands;

#[test]
fn set_then_get_returns_the_value() {
    let host = "127.0.0.1";
    let port = 4444;
    let server_process = start_cache_server(host, port, 4, 0);
    let _process_guard = scopeguard::guard(server_process, |mut child| {
        let _ = child.kill();
        let _ = child.wait();
    });
    let mut connection = connect(host, port);
    println!("Got connection");

    let res: String = connection.set("name", "somesh").unwrap();
    assert_eq!(res, "Ok");
    let value: String = connection.get("name").unwrap();
    assert_eq!(value, "somesh");
}
