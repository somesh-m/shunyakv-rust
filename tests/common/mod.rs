use redis::Connection;
use std::{
    fs, io,
    path::PathBuf,
    process::{Child, Command, ExitStatus, Stdio},
    thread,
    time::Duration,
};

pub struct CacheServer {
    child: Child,
    config_path: PathBuf,
}

impl CacheServer {
    pub fn kill(&mut self) -> io::Result<()> {
        self.child.kill()
    }

    pub fn wait(&mut self) -> io::Result<ExitStatus> {
        self.child.wait()
    }
}

impl Drop for CacheServer {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.config_path);
    }
}

pub fn start_cache_server(
    host: &str,
    port: u16,
    shard_count: usize,
    key_count: usize,
) -> CacheServer {
    let max_memory = if key_count == 0 {
        1024 * 1024 * 1024
    } else {
        std::mem::size_of::<shard_rt::cachelib::datatype::Value>()
            * key_count
            * shard_count
    };
    let port = port.to_string();
    let shard_count = shard_count.to_string();
    let config_path =
        std::env::temp_dir().join(format!("shard-rt-test-{}-{port}.conf", std::process::id()));
    fs::write(
        &config_path,
        format!("shard_count = {shard_count}\nmax_memory = {max_memory}b\ncluster-enabled no\n"),
    )
    .expect("failed to write test server config");

    let child = Command::new(env!("CARGO_BIN_EXE_shard-rt"))
        .args([
            "--config",
            config_path.to_str().expect("test config path is not UTF-8"),
            "--host",
            host,
            "--port",
            &port,
            "--shard-count",
            &shard_count,
        ])
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("failed to start server");

    CacheServer { child, config_path }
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
