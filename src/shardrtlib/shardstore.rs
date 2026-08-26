use std::hash::Hash;

use crate::shardrtlib::storage::{
    memorymanager::{MemoryError, MemoryStrategy},
    storagemanager::{StorageError, StorageManager},
};

pub struct ShardStore<K, T, S>
where
    S: MemoryStrategy<T>,
{
    storage: StorageManager<K, T, S>,
}

impl<K, T, S> ShardStore<K, T, S>
where
    K: Eq + Hash,
    S: MemoryStrategy<T>,
    S::Handle: Copy,
{
    pub fn new(storage: StorageManager<K, T, S>) -> Self {
        Self { storage }
    }

    pub fn upsert(&mut self, key: K, value: T) -> Result<(), StorageError> {
        self.storage.upsert(key, value)
    }

    pub fn get(&self, key: &K) -> Option<&T> {
        self.storage.get(key)
    }

    pub fn remove(&mut self, key: &K) -> Result<(), MemoryError> {
        self.storage.remove(key)
    }
}
