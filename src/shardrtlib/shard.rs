use tokio::sync::mpsc::Sender;

use crate::cachelib::datatype::Value;
use crate::shardrtlib::mesh::ShardMessage;
use crate::shardrtlib::pending::PendingRequests;
use crate::shardrtlib::readbufferpool::{BufferPool, PooledBuffer};
use crate::shardrtlib::shardstore::ShardStore;
use crate::shardrtlib::storage::evictionmanager::EvictionManager;
use crate::shardrtlib::storage::memorymanager::{MemoryManager, MemoryStats};
use crate::shardrtlib::storage::objectpool::{ObjectPool, PoolHandle};
use crate::shardrtlib::storage::sieve::Sieve;
use crate::shardrtlib::storage::storagemanager::StorageManager;

use super::core::{SystemInfo, fetch_core_info, fetch_total_memory};
use super::mesh::{Mesh, ShardEndpoints};
use super::pin::pin_current_to_core;

use std::cell::{Cell, RefCell};
use std::sync::{Arc, OnceLock};
use std::thread::{self, JoinHandle};

pub struct ForwardedMetric {
    pub forwarded_count: u64,
    pub delay: f64,
}

type LocalShardStore = ShardStore<String, Value, ObjectPool<Value>, Sieve<PoolHandle>>;
thread_local! {
    static CURRENT_SHARD_ID: Cell<Option<usize>> = const { Cell::new(None) };
    static CURRENT_CORE_ID: Cell<Option<usize>> = const { Cell::new(None) };
    static PENDING_REQUESTS: RefCell<Option<PendingRequests>> = const { RefCell::new(None) };
    static NEXT_REQUEST_ID: Cell<u64> = const { Cell::new(0) };
    static SHARD_STORE: RefCell<Option<LocalShardStore>> = RefCell::new(None);
    static POOLED_BUFFER: RefCell<Option<BufferPool>> = const { RefCell::new(None) };
    static OUTBOUND: RefCell<Option<Arc<Vec<Sender<ShardMessage>>>>> = const { RefCell::new(None) };
    static FORWARDED_COUNT: Cell<u64> = const { Cell::new(0) };
    static FORWARDED_DELAY: Cell<f64> = const { Cell::new(0.0) };
}

static SHARD_COUNT: OnceLock<usize> = OnceLock::new();

pub fn with_shard_store<F, R>(f: F) -> R
where
    F: FnOnce(&mut LocalShardStore) -> R,
{
    SHARD_STORE.with(|store| {
        let mut store = store.borrow_mut();

        let store = store.as_mut().expect("shard store not initialized");

        f(store)
    })
}

pub fn record_forwarded_count() {
    FORWARDED_COUNT.with(|count| count.set(count.get() + 1))
}

pub fn record_forwarded_delay(delta: f64) {
    FORWARDED_DELAY.with(|duration| {
        duration.set(duration.get() + delta);
    })
}

pub fn get_forwarded_metrics() -> ForwardedMetric {
    ForwardedMetric {
        forwarded_count: FORWARDED_COUNT.get(),
        delay: FORWARDED_DELAY.get(),
    }
}

pub fn get_stats() -> MemoryStats {
    with_shard_store(|store| store.stats())
}

pub fn current_outbound(target_shard: usize) -> Sender<ShardMessage> {
    OUTBOUND.with(|o| {
        o.borrow()
            .as_ref()
            .expect("current_outbound() called outside a shard thread")[target_shard]
            .clone()
    })
}

pub fn buffer_pool() -> BufferPool {
    POOLED_BUFFER.take().unwrap()
}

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
    entry_count: usize,
}

// Build shard config
pub fn build_shard_config(shard_count: usize, entry_count: usize) -> ShardConfigs {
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

    let entry_count = if entry_count == 0 {
        usize::try_from(fetch_total_memory() / size_of::<Value>() as u64).unwrap_or(usize::MAX)
            / shard_count
    } else {
        entry_count
    };

    ShardConfigs {
        shard_count: configs.len(),
        configs,
        entry_count,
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

                    OUTBOUND.with(|o| {
                        *o.borrow_mut() = Some(Arc::new(endpoints.outbound.clone()));
                    });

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

                    POOLED_BUFFER.with(|id| {
                        *id.borrow_mut() = Some(BufferPool::new(1024));
                    });

                    SHARD_STORE.with(|store| {
                        let capacity = self.entry_count;
                        let pool = ObjectPool::<Value>::new(capacity);
                        let sieve = Sieve::new(capacity);
                        let memory = MemoryManager::new(pool);
                        let eviction = EvictionManager::new(sieve);
                        let storage = StorageManager::new(memory, eviction);
                        let shard_store = ShardStore::new(storage);

                        *store.borrow_mut() = Some(shard_store);
                    });

                    FORWARDED_COUNT.with(|count| {
                        count.set(0);
                    });

                    FORWARDED_DELAY.with(|delay| {
                        delay.set(0.0);
                    });

                    body(endpoints);
                })
            })
            .collect()
    }
}
