use regex::Regex;
use std::{
    env,
    path::PathBuf,
    process::{Child, Command, Stdio},
    thread::sleep,
    time::Duration,
};

fn start_cache_server() -> Child {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let build_status = Command::new("cargo")
        .args(["build", "--release", "--bin", "shard-rt"])
        .current_dir(&manifest_dir)
        .status()
        .expect("failed to build shard-rt in release mode");
    assert!(build_status.success(), "release build failed");

    let target_dir = env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| manifest_dir.join("target"));
    let target_dir = if target_dir.is_relative() {
        manifest_dir.join(target_dir)
    } else {
        target_dir
    };
    let binary = target_dir
        .join("release")
        .join(format!("shard-rt{}", env::consts::EXE_SUFFIX));

    Command::new(binary)
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("failed to start server")
}

#[test]
#[ignore = "requires redis-benchmark and a dedicated performance environment"]
fn test_base_perf() {
    let server_process = start_cache_server();
    sleep(Duration::from_secs(5));
    let _process_guard = scopeguard::guard(server_process, |mut child| {
        let _ = child.kill();
        let _ = child.wait();
    });

    let output = Command::new("redis-benchmark")
        .args([
            "-h",
            "127.0.0.1",
            "-p",
            "4444",
            "-n",
            "10000000",
            "-r",
            "1000000",
            "-c",
            "96",
            "--threads",
            "16",
            "-k",
            "1",
            "-t",
            "set,get",
            "--csv",
        ])
        .output()
        .expect("Failed to start local redis-benchmark. Please install redis-tool ");

    if !output.status.success() {
        panic!(
            "redis-benchmark failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    println!(
        "🚀 [Linux Host Net] Running redis-benchmark against port {}...",
        "4444"
    );

    let stdout_string = String::from_utf8_lossy(&output.stdout).to_string();

    println!("\n📊 --- Benchmark CSV Output ---");
    println!("{}", stdout_string);
    println!("--------------------------------\n");

    // 3. Parse and assert on target performance metrics using Regex
    // CSV format looks like: "SET","125000.00"
    let re = Regex::new(r#""(?P<cmd>SET|GET)","(?P<rps>\d+\.\d+)""#).unwrap();

    let mut set_rps = 0.0;
    let mut get_rps = 0.0;

    for caps in re.captures_iter(&stdout_string) {
        let cmd = &caps["cmd"];
        let rps: f64 = caps["rps"].parse().unwrap_or(0.0);

        if cmd == "SET" {
            set_rps = rps;
        }
        if cmd == "GET" {
            get_rps = rps;
        }
    }

    println!(
        "📈 Parsed Metrics -> SET: {:.2} RPS | GET: {:.2} RPS",
        set_rps, get_rps
    );

    // 4. Set your performance budget baseline floor
    let min_acceptable_rps = 500000.0; // Fail the build if throughput degrades below 30k RPS

    assert!(
        set_rps > min_acceptable_rps,
        "Performance regression! SET RPS was only {}",
        set_rps
    );
    assert!(
        get_rps > min_acceptable_rps,
        "Performance regression! GET RPS was only {}",
        get_rps
    );
}
