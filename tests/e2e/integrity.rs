#[path = "../common/mod.rs"]
mod common;

use common::{connect, start_cache_server};
use redis::Commands;

#[test]
fn integrity_check_set_get_base() {
    let host = "127.0.0.1";
    let port = 4445;
    let server_process = start_cache_server(host, port, 4, 0);
    let _process_guard = scopeguard::guard(server_process, |mut child| {
        let _ = child.kill();
        let _ = child.wait();
    });
    let mut connection = connect(host, port);

    for i in 0..1000 {
        let key = format!("key_{i}");
        let value = format!("value_{i}");
        let res: String = connection.set(key, value).unwrap();
        assert_eq!(res, "Ok");
    }

    for i in 0..1000 {
        let key = format!("key_{i}");
        let expected_value = format!("value_{i}");
        let actual_value: String = connection.get(key).unwrap();
        assert_eq!(actual_value, expected_value);
    }
}

#[test]
fn integrity_check_set_get_overwrite() {
    let host = "127.0.0.1";
    let port = 4446;
    let server_process = start_cache_server(host, port, 4, 0);
    let _process_guard = scopeguard::guard(server_process, |mut child| {
        let _ = child.kill();
        let _ = child.wait();
    });
    let mut connection = connect(host, port);

    for i in 0..1000 {
        let key = format!("key_{i}");
        let value = format!("value_{i}");
        let res: String = connection.set(key, value).unwrap();
        assert_eq!(res, "Ok");
    }

    for i in 500..1000 {
        let key = format!("key_{i}");
        let value = format!("overwrite_{i}");
        let res: String = connection.set(key, value).unwrap();
        assert_eq!(res, "Ok");
    }

    for i in 0..500 {
        let key = format!("key_{i}");
        let expected_value = format!("value_{i}");
        let actual_value: String = connection.get(key).unwrap();
        assert_eq!(actual_value, expected_value);
    }

    for i in 500..1000 {
        let key = format!("key_{i}");
        let expected_value = format!("overwrite_{i}");
        let actual_value: String = connection.get(key).unwrap();
        assert_eq!(actual_value, expected_value);
    }
}

#[test]
fn integrity_check_set_get_not_available() {
    let host = "127.0.0.1";
    let port = 4447;
    let server_process = start_cache_server(host, port, 4, 0);
    let _process_guard = scopeguard::guard(server_process, |mut child| {
        let _ = child.kill();
        let _ = child.wait();
    });
    let mut connection = connect(host, port);

    for i in 0..1000 {
        let key = format!("key_{i}");
        let value = format!("value_{i}");
        let res: String = connection.set(key, value).unwrap();
        assert_eq!(res, "Ok");
    }

    for i in 1000..2000 {
        let key = format!("key_{i}");
        let expected_value = format!("-1");
        let actual_value: String = connection.get(key).unwrap();
        assert_eq!(actual_value, expected_value);
    }
}

#[test]
fn integrity_check_set_get_key_case_check() {
    let host = "127.0.0.1";
    let port = 4448;
    let server_process = start_cache_server(host, port, 4, 0);
    let _process_guard = scopeguard::guard(server_process, |mut child| {
        let _ = child.kill();
        let _ = child.wait();
    });
    let mut connection = connect(host, port);

    for i in 0..1000 {
        let mut key = format!("key_{i}");
        let mut value = format!("value_{i}");

        let res: String = connection.set(key, value).unwrap();
        assert_eq!(res, "Ok");

        key = format!("KEY_{i}");
        value = format!("VALUE_{i}");

        let res: String = connection.set(key, value).unwrap();
        assert_eq!(res, "Ok");
    }

    for i in 0..1000 {
        let mut key = format!("key_{i}");
        let mut expected_value = format!("value_{i}");

        let mut actual_value: String = connection.get(key).unwrap();
        assert_eq!(actual_value, expected_value);

        key = format!("KEY_{i}");
        expected_value = format!("VALUE_{i}");
        actual_value = connection.get(key).unwrap();
        assert_eq!(actual_value, expected_value);
    }
}
