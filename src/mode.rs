use std::{fs::read_to_string, net::Ipv4Addr, path::PathBuf};

use uuid::Uuid;

use crate::{
    cluster::topology::types::Topology,
    configreader::Config,
    mode::{
        FatalStartupError::NodeIdCorrupt,
        TopologyCheckResult::{CorruptTopology, NotPresent, ValidTopology},
    },
};

/// Defines how the server should initialize during startup.
///
/// The startup mode is determined by whether clustering is enabled and by the
/// availability/validity of persisted node identity and topology information.
///
/// # Variants
///
/// - `Bootstrap`
///   Cluster mode is enabled, but no topology file exists yet.
///   The node may be added to a cluster later; until then, it owns the entire
///   keyspace for now.
///
/// - `Restart`
///   Cluster mode is enabled and both the node ID and topology are available.
///   The node restores its assigned keyslots from the persisted topology.
///
/// - `Recover`
///   Cluster mode is enabled and the node has a valid node ID, but the local
///   topology is missing or corrupt.
///   The node must contact known cluster members, recover the topology, and
///   determine its assigned keyslots.
///
/// - `Standalone`
///   Cluster mode is disabled.
///   The node operates independently and owns the entire keyspace.
pub enum StartupMode {
    Bootstrap,
    Restart,
    Recover,
    Standalone,
}

pub enum StartupOutcome {
    Ready {
        mode: StartupMode,
        node_id: Uuid,
        topology: Option<Topology>,
    },
    Fatal(FatalStartupError),
}

pub enum FatalStartupError {
    NodeIdCorrupt,
    TopologyCorruptAndUnreachable,
}

enum TopologyCheckResult {
    ValidTopology(Topology),
    CorruptTopology,
    NotPresent,
}

#[derive(PartialEq)]
enum NodeIdCheckResult {
    ValidNodeId(uuid::Uuid),
    CorruptNodeId,
    NotPresent,
}

impl StartupMode {
    pub fn detect_mode(
        config: &Config,
        topology_path: &PathBuf,
        node_id_path: &PathBuf,
    ) -> StartupOutcome {
        let topology_result = check_if_topology_exists(&topology_path);
        let node_id_result = check_if_node_id_exists(&node_id_path);

        let tmp_node_id = match node_id_result {
            NodeIdCheckResult::ValidNodeId(uuid) => uuid,

            NodeIdCheckResult::CorruptNodeId | NodeIdCheckResult::NotPresent => {
                if config.is_cluster {
                    //I started in cluster mode and without valid node id I cannot identify myself in the network. so aborting!!!
                    return StartupOutcome::Fatal(NodeIdCorrupt);
                }

                generate_new_node_id()
            }
        };

        if !config.is_cluster {
            persist_node_id(tmp_node_id, &node_id_result);
            return StartupOutcome::Ready {
                mode: StartupMode::Standalone,
                node_id: tmp_node_id,
                topology: None,
            };
        }

        match topology_result {
            TopologyCheckResult::ValidTopology(topo) => {
                persist_node_id(tmp_node_id, &node_id_result);
                StartupOutcome::Ready {
                    mode: StartupMode::Restart,
                    node_id: tmp_node_id,
                    topology: Some(topo),
                }
            }
            TopologyCheckResult::NotPresent => {
                persist_node_id(tmp_node_id, &node_id_result);
                StartupOutcome::Ready {
                    mode: StartupMode::Bootstrap,
                    node_id: tmp_node_id,
                    topology: None,
                }
            }
            TopologyCheckResult::CorruptTopology => {
                persist_node_id(tmp_node_id, &node_id_result);
                if matches!(node_id_result, NodeIdCheckResult::ValidNodeId(_)) {
                    StartupOutcome::Ready {
                        mode: StartupMode::Recover,
                        node_id: tmp_node_id,
                        topology: None,
                    }
                } else {
                    StartupOutcome::Fatal(NodeIdCorrupt)
                }
            }
        }
    }
}

fn check_if_topology_exists(path: &PathBuf) -> TopologyCheckResult {
    match read_to_string(path) {
        Ok(content) => match serde_json::from_str::<Topology>(&content) {
            Ok(topo) => ValidTopology(topo),
            Err(_) => CorruptTopology,
        },
        Err(_) => NotPresent,
    }
}

fn check_if_node_id_exists(path: &PathBuf) -> NodeIdCheckResult {
    match read_to_string(path) {
        Ok(content) => match content.trim().parse::<uuid::Uuid>() {
            Ok(uuid) => NodeIdCheckResult::ValidNodeId(uuid),
            Err(_) => NodeIdCheckResult::CorruptNodeId,
        },
        Err(_) => NodeIdCheckResult::NotPresent,
    }
}

fn generate_new_node_id() -> Uuid {
    uuid::Uuid::new_v4()
}

fn persist_node_id(id: Uuid, result: &NodeIdCheckResult) {
    if *result == NodeIdCheckResult::CorruptNodeId || *result == NodeIdCheckResult::NotPresent {}
}
