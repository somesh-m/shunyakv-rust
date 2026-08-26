use crate::shardrtlib::pending::PendingRequests;

use super::core::{SystemInfo, fetch_core_info};
use super::mesh::{Mesh, ShardEndpoints};
use super::pin::pin_current_to_core;

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::rc::Rc;
use std::task::Poll::Pending;
use std::thread::{self, JoinHandle};

use std::sync::OnceLock;

thread_local! {
    static CURRENT_SHARD_ID: Cell<Option<usize>> = const { Cell::new(None) };
    static CURRENT_CORE_ID: Cell<Option<usize>> = const { Cell::new(None) };
    static PENDING_REQUESTS: RefCell<Option<PendingRequests>> = const { RefCell::new(None) };
    static NEXT_REQUEST_ID: Cell<u64> = const { Cell::new(0) };
}

static SHARD_COUNT: OnceLock<usize> = OnceLock::new();

pub fn shard_count() -> usize {
    *SHARD_COUNT.get().expect("shard runtime not initialized")
}

pub fn current_shard_id() -> usize {
    CURRENT_SHARD_ID.with(|id| {
        id.get()
            .expect("current_shard_id() called outside a shard thread")
    })
}

pub fn current_core_id() -> usize {
    CURRENT_CORE_ID.with(|id| {
        id.get()
            .expect("current_core_id() called outside a shard thread")
    })
}

pub fn current_pending_request() -> PendingRequests {
    PENDING_REQUESTS.with(|id| {
        id.borrow()
            .clone()
            .expect("current pending request() called outside a shard thread")
    })
}

pub fn next_request_id() -> u64 {
    NEXT_REQUEST_ID.with(|id| {
        let current = id.get();
        id.set(current + 1);
        current
    })
}

#[derive(Clone)]
struct ShardConfig {
    shard_id: usize,
    core_id: usize,
}

pub struct ShardConfigs {
    configs: Vec<ShardConfig>,
    shard_count: usize,
}

// Build shard config
pub fn build_shard_config(shard_count: usize) -> ShardConfigs {
    let system_info: SystemInfo = fetch_core_info();
    let mut configs: Vec<ShardConfig> = Vec::new();
    if let Some(core_info) = system_info.core_info {
        if shard_count > core_info.len() {
            eprintln!(
                "requested {shard_count} shards, but only {} CPU cores are available",
                core_info.len()
            );
        }
        for (idx, info) in core_info.iter().take(shard_count).enumerate() {
            configs.push(ShardConfig {
                shard_id: idx,
                core_id: info.primary,
            });
        }
    }

    SHARD_COUNT
        .set(configs.len())
        .expect("shard count already initialized");

    ShardConfigs {
        shard_count: configs.len(),
        configs,
    }
}

impl ShardConfigs {
    pub fn spawn_shards<F>(self, body: F) -> Vec<JoinHandle<()>>
    where
        F: Fn(ShardEndpoints) + Send + Clone + 'static,
    {
        let mut mesh = Mesh::new(self.shard_count, 1000);
        self.configs
            .into_iter()
            .map(|config| {
                let body = body.clone();
                let endpoints = mesh.take_endpoints(config.shard_id);
                thread::spawn(move || {
                    pin_current_to_core(config.core_id);

                    CURRENT_SHARD_ID.with(|id| {
                        id.set(Some(config.shard_id));
                    });

                    CURRENT_CORE_ID.with(|id| {
                        id.set(Some(config.core_id));
                    });

                    NEXT_REQUEST_ID.with(|id| {
                        id.set(0);
                    });

                    PENDING_REQUESTS.with(|id| {
                        *id.borrow_mut() = Some(PendingRequests::new());
                    });

                    body(endpoints);
                })
            })
            .collect()
    }
}
