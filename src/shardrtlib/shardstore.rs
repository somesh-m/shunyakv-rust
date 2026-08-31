use std::hash::Hash;

use crate::shardrtlib::storage::{
    evictionstrategy::EvictionStrategy,
    memorymanager::{MemoryError, MemoryStats, MemoryStrategy},
    storagemanager::{StorageError, StorageManager},
};

pub struct ShardStore<K, T, M, E>
where
    M: MemoryStrategy<T>,
    E: EvictionStrategy<M::Handle>,
{
    storage: StorageManager<K, T, M, E>,
}

impl<K, T, M, E> ShardStore<K, T, M, E>
where
    K: Eq + Hash,
    M: MemoryStrategy<T>,
    M::Handle: Eq,
    E: EvictionStrategy<M::Handle>,
{
    pub fn new(storage: StorageManager<K, T, M, E>) -> Self {
        Self { storage }
    }

    pub fn upsert(&mut self, key: K, value: T) -> Result<(), StorageError> {
        self.storage.upsert(key, value)
    }

    pub fn get(&mut self, key: &K) -> Option<&T> {
        self.storage.get(key)
    }

    pub fn remove(&mut self, key: &K) -> Result<(), MemoryError> {
        self.storage.remove(key)
    }

    pub fn stats(&self) -> MemoryStats {
        self.storage.stats()
    }
}
