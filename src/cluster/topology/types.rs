use std::{collections::HashMap, path::Path};

use serde::{Deserialize, Serialize};
use tokio::{fs, io::AsyncWriteExt};
use uuid::Uuid;

#[derive(Debug, PartialEq, Clone, Serialize, Deserialize)]
pub struct KeySlot {
    pub start: u128,
    pub end: u128,
}

impl KeySlot {
    pub fn width(&self) -> u128 {
        self.end - self.start + 1
    }

    pub fn default() -> KeySlot {
        KeySlot {
            start: 0,
            end: u64::MAX as u128 + 1,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerNode {
    addr: String,
    max_memory: usize,
    shard_count: usize,
    key_slot: KeySlot,
    peer_type: PeerType,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum PeerType {
    Owner,
    Remote,
}

impl PeerType {
    const fn as_str(&self) -> &'static str {
        match self {
            Self::Owner => "owner",
            Self::Remote => "remote",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Topology {
    pub version: u64,
    map: HashMap<uuid::Uuid, PeerNode>,
}

impl Topology {
    pub fn get_key_slot(&self, id: Uuid) -> KeySlot {
        self.map.get(&id).unwrap().key_slot.clone()
    }

    pub fn get_version(&self) -> u64 {
        self.version
    }
}

// impl Topology {
//     fn to_json(&self) -> String {
//         let mut response = json::JsonValue::new_object();
//         for (node_id, peer) in &self.topology {
//             response[node_id.to_string()] = json::object! {
//                 addr: peer.addr.to_string(),
//                 max_memory: peer.max_memory,
//                 shard_count: peer.shard_count,
//                 key_start: peer.key_slot.start.to_string(),
//                 key_end: peer.key_slot.end.to_string(),
//                 peer_type: peer.peer_type.as_str(),
//             };
//         }

//         response.dump()
//     }

//     fn from_json(value: &str) -> Option<Self> {
//         let value = json::parse(value).ok()?;
//         let mut topology = HashMap::with_capacity(value.len());

//         for (node_id, peer) in value.entries() {
//             topology.insert(
//                 node_id.parse().ok()?,
//                 PeerNode {
//                     addr: peer["addr"].as_str()?.parse().ok()?,
//                     max_memory: peer["max_memory"].as_usize()?,
//                     shard_count: peer["shard_count"].as_usize()?,
//                     key_slot: KeySlot {
//                         start: peer["key_start"].as_str()?.parse().ok()?,
//                         end: peer["key_end"].as_str()?.parse().ok()?,
//                     },
//                     peer_type: match peer["peer_type"].as_str()? {
//                         "owner" => PeerType::Owner,
//                         "remote" => PeerType::Remote,
//                         _ => return None,
//                     },
//                 },
//             );
//         }

//         Some(Self { version: (), topology: () } { topology })
//     }
// }

#[derive(Debug)]
pub enum TopologyError {
    Io(std::io::Error),
    Serialize(serde_json::Error),
    Stale { attempted: u64, current: u64 },
}

pub async fn persist_atomic(path: &Path, topology: &Topology) -> Result<(), TopologyError> {
    let temp_path = path.with_extension("tmp");
    let bytes = serde_json::to_vec_pretty(topology).map_err(TopologyError::Serialize)?;

    {
        let mut f = fs::File::create(&temp_path)
            .await
            .map_err(TopologyError::Io)?;
        f.write_all(&bytes).await.map_err(TopologyError::Io)?;
        f.sync_all().await.map_err(TopologyError::Io)?;
    }

    // Atomic Swap
    fs::rename(&temp_path, path)
        .await
        .map_err(TopologyError::Io)?;

    if let Some(dir) = path.parent() {
        let dir_file = fs::File::open(dir).await.map_err(TopologyError::Io)?;
        dir_file.sync_all().await.map_err(TopologyError::Io)?;
    }

    Ok(())
}
