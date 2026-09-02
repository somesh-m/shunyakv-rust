use json::from;
use log::{debug, error, info, trace, warn};
use std::{path::PathBuf, thread};

use crate::{
    cachelib::commands::info,
    cluster::{clusterserver::admin_listen, topology::topologywriter::init_topology},
    cmd::CmdArgs,
    configreader::Config,
    crossshardhandler::cross_shard_handler,
    mode::{FatalStartupError, StartupMode, StartupOutcome},
    nwlib::uring::UringConfig,
    requesthandler::request_handler,
    utility::nodeid::init_node_id,
};

fn init() {
    env_logger::init();
    let topology_path = PathBuf::from("node.topology");
    let node_id_path = PathBuf::from("node.id");

    // Read the CLI args
    let cli = CmdArgs::parse();

    // Config File + CLI override merge
    let mut config = Config::load(&cli);
    info!(
        "Server started with this config \n Shard Count: {} \n Max Memory (GB) : {} \n Host: {} \n Port: {} \n Cluster Mode: {}",
        config.shard_count,
        config.max_memory / (1024 * 1024 * 1024),
        config.host,
        config.port,
        config.is_cluster
    );

    //Future: Validate the config here

    //Future: Initialize the log level here
    config.node_id = Some(init_node_id(PathBuf::from("node.id")));
    info!("node id established: {:?}", config.node_id);

    let outcome: StartupOutcome = StartupMode::detect_mode(&config, &topology_path, &node_id_path);

    match outcome {
        StartupOutcome::Fatal(err) => match err {
            FatalStartupError::NodeIdCorrupt => {
                panic!("Node ID is corrupt. Cannot start in cluster mode.")
            }
            FatalStartupError::TopologyCorruptAndUnreachable => {
                panic!("Cannot reach other nodes in netowork. Aborting !!!")
            }
        },
        StartupOutcome::Ready {
            mode,
            node_id,
            topology,
        } => match mode {
            StartupMode::Standalone => run_standalone_mode(),
            StartupMode::Bootstrap => create_fresh_topology(),
            StartupMode::Recover => meet_and_recover_topology(),
            StartupMode::Restart => start_gossip_server(),
        },
    }

    start_core_loop();
}

fn meet_and_recover_topology() {}

fn create_fresh_topology() {}

fn run_standalone_mode() {}

fn start_gossip_server() {
    let _admin_server = thread::spawn(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("Failed to create gossip server runtime")
            .block_on(async {
                if let Err(error) = admin_listen().await {
                    eprintln!("Gossip server error: {}", error);
                }
            });
    });
}

fn start_core_loop() {
    let server = UringConfig::new();
    server.start(request_handler, cross_shard_handler);
}
