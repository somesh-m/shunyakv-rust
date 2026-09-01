use serde::{Deserialize, Serialize};
use std::io::Cursor;

pub type NodeId = u64;
pub type RaftGroupId = usize;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum RaftCommand {
    Upsert { key: String, value: Vec<u8> },

    Delete { key: String },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum RaftResponse {
    Ok,
    Deleted(bool),
}

openraft::declare_raft_types!(
    pub ShunyaRaftConfig:
    D = RaftCommand,
    R = RaftResponse,
    NodeId = NodeId,
    Node = openraft::BasicNode,
);
