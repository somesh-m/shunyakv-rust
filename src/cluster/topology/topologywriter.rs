use std::{
    fs::read_to_string,
    sync::{Arc, OnceLock},
};

use arc_swap::ArcSwap;
use tokio::sync::{mpsc, oneshot};

use crate::cluster::topology::types::{Topology, TopologyError, persist_atomic};

use std::io::ErrorKind;

#[derive(Debug)]
pub enum LoadError {
    NotFound,                   // no decision made yet -- caller must bootstrap/join
    Corrupt(serde_json::Error), // file exists but is bad -- don't silently ignore
    Io(std::io::Error),         // some other IO failure -- don't silently ignore
}

pub(crate) enum TopologyCommand {
    Update {
        new_topology: Topology,
        reply: oneshot::Sender<Result<(), TopologyError>>,
    },
}

struct TopologyActor {
    path: std::path::PathBuf,
    current: Arc<ArcSwap<Topology>>,
    rx: mpsc::Receiver<TopologyCommand>,
}

impl TopologyActor {
    async fn run(mut self) {
        while let Some(cmd) = self.rx.recv().await {
            match cmd {
                TopologyCommand::Update {
                    new_topology,
                    reply,
                } => {
                    let current_version = self.current.load().version;
                    if new_topology.version <= current_version {
                        let _ = reply.send(Err(TopologyError::Stale {
                            attempted: new_topology.version,
                            current: current_version,
                        }));
                        continue;
                    }

                    let result = persist_atomic(&self.path, &new_topology).await;
                    match result {
                        Ok(()) => {
                            self.current.store(Arc::new(new_topology));
                            let _ = reply.send(Ok(()));
                        }
                        Err(error) => {
                            let _ = reply.send(Err(error));
                        }
                    }
                }
            }
        }
    }
}

#[derive(Clone)]
pub struct TopologyHandle {
    reader: Arc<ArcSwap<Topology>>,
    tx: mpsc::Sender<TopologyCommand>,
}

impl TopologyHandle {
    pub fn snapshot(&self) -> Arc<Topology> {
        self.reader.load_full()
    }

    pub async fn update(&self, new_topology: Topology) -> Result<(), TopologyError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(TopologyCommand::Update {
                new_topology,
                reply: reply_tx,
            })
            .await
            .expect("topology actor task unreachable");
        reply_rx.await.expect("actor dropped reply channel")
    }
}

static TOPOLOGY_HANDLE: OnceLock<TopologyHandle> = OnceLock::new();

pub async fn init_topology(path: std::path::PathBuf) -> TopologyHandle {
    let initial = match load_topology_file(&path) {
        Ok(topo) => topo, // restart: resume known state
        Err(LoadError::NotFound) => match mode {
            StartupMode::Bootstrap => bootstrap_owning_all_slots(),
            StartupMode::Join { seeds } => cluster_meet(&seeds)
                .await
                .expect("could not reach any seed to join cluster"),
        },
        Err(LoadError::Corrupt(e)) => panic!("topology file is corrupt, refusing to guess: {e}"),
        Err(LoadError::Io(e)) => panic!("could not read topology file: {e}"),
    };
    let reader = Arc::new(ArcSwap::from_pointee(initial));
    let (tx, rx) = mpsc::channel(64); // bounded -- admin traffic isn't hot-path, small buffer is fine

    let actor = TopologyActor {
        path,
        current: reader.clone(),
        rx,
    };
    tokio::spawn(actor.run());

    let handle = TopologyHandle { reader, tx };
    TOPOLOGY_HANDLE.set(handle.clone()).ok();
    handle
}

pub fn topology() -> TopologyHandle {
    TOPOLOGY_HANDLE
        .get()
        .expect("topology not initialized")
        .clone()
}

fn load_topology_file(path: &std::path::Path) -> Result<Topology, LoadError> {
    let contents = match read_to_string(path) {
        Ok(c) => c,
        Err(e) if e.kind() == ErrorKind::NotFound => return Err(LoadError::NotFound),
        Err(e) => return Err(LoadError::Io(e)),
    };
    serde_json::from_str(&contents).map_err(LoadError::Corrupt)
}
