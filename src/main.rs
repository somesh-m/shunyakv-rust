use log::{debug, error, info, trace, warn};
use std::{fs::read_to_string, path::PathBuf, thread};
use uuid::Uuid;

use shard_rt::{
    cluster::{
        clusterserver::admin_listen,
        topology::{
            topologywriter::init_topology,
            types::{KeySlot, Topology},
        },
    },
    cmd::CmdArgs,
    configreader::{Config, SYSTEM_CONFIG},
    crossshardhandler::cross_shard_handler,
    mode::{FatalStartupError, StartupMode, StartupOutcome},
    nwlib::uring::UringConfig,
    requesthandler::request_handler,
};
const TOPOLOGY_PATH: &str = "node.topology";
const NODE_ID_PATH: &str = "node.id";

fn main() {
    env_logger::init();
    let topology_path = PathBuf::from(TOPOLOGY_PATH);
    let node_id_path = PathBuf::from(NODE_ID_PATH);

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

    let outcome: StartupOutcome = StartupMode::detect_mode(&config, &topology_path, &node_id_path);

    config.node_id = Some(
        read_to_string(&node_id_path)
            .unwrap()
            .trim()
            .parse::<Uuid>()
            .expect("Failed to read node id"),
    );

    info!("node id established: {:?}", config.node_id.unwrap());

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
            StartupMode::Standalone => init_standalone_mode(&mut config),
            StartupMode::Bootstrap => init_bootstrap_mode(&mut config),
            StartupMode::Recover => meet_and_recover_topology(&mut config),
            StartupMode::Restart => restart_cluster(&mut config, topology.as_ref(), node_id),
        },
    }
    SYSTEM_CONFIG.set(config).unwrap();
    start_core_loop();
}

fn meet_and_recover_topology(config: &mut Config) {
    init_topology(None, PathBuf::from(TOPOLOGY_PATH));
}

fn restart_cluster(config: &mut Config, topology: Option<&Topology>, node_id: Uuid) {
    config.key_slot = topology.map(|topology| assigned_key_slot(topology, node_id));
    init_topology(None, PathBuf::from(TOPOLOGY_PATH));
    start_gossip_server();
}

fn init_bootstrap_mode(config: &mut Config) {
    config.key_slot = Some(default_key_assignment());
    init_topology(None, PathBuf::from(TOPOLOGY_PATH));
    start_gossip_server();
}

fn init_standalone_mode(config: &mut Config) {
    // Do any standalone mode specfic initializations here
    // Assign the default key slot
    config.key_slot = Some(default_key_assignment());
}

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

fn default_key_assignment() -> KeySlot {
    KeySlot {
        start: 0,
        end: u64::MAX as u128 + 1,
    }
}

fn assigned_key_slot(topology: &Topology, node_id: Uuid) -> KeySlot {
    topology.get_key_slot(node_id)
}
