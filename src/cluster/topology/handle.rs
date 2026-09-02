use std::{
    fs::read_to_string,
    sync::{Arc, OnceLock},
};

use arc_swap::ArcSwap;
use tokio::sync::{mpsc, oneshot};

use crate::cluster::topology::{
    topologywriter::TopologyCommand,
    types::{Topology, TopologyError},
};

