use std::{collections::hash_map::Entry, hash::Hash};

use crate::shardrtlib::storage::{
    indexmanager::IndexManager,
    memorymanager::{MemoryError, MemoryManager, MemoryStrategy},
};

pub enum StorageError {
    InvalidHandle,
    Memory(MemoryError),
}

impl From<MemoryError> for StorageError {
    fn from(error: MemoryError) -> Self {
        StorageError::Memory(error)
    }
}

pub struct StorageManager<K, T, S>
where
    S: MemoryStrategy<T>,
{
    memory: MemoryManager<T, S>,
    index: IndexManager<K, S::Handle>,
}

impl<K, T, S> StorageManager<K, T, S>
where
    K: Eq + Hash,
    S: MemoryStrategy<T>,
{
    pub fn new(memory: MemoryManager<T, S>) -> Self {
        Self {
            memory,
            index: IndexManager::new(),
        }
    }
    pub fn upsert(&mut self, key: K, value: T) -> Result<(), StorageError> {
        match self.index.entry(key) {
            Entry::Occupied(entry) => {
                let handle = *entry.get();

                let existing = self
                    .memory
                    .get_mut(handle)
                    .ok_or(StorageError::InvalidHandle)?;

                *existing = value;
            }

            Entry::Vacant(entry) => {
                let handle = self.memory.allocate(value).map_err(StorageError::Memory)?;
                entry.insert(handle);
            }
        }

        Ok(())
    }

    pub fn get(&self, key: &K) -> Option<&T> {
        let handle = self.index.get(key)?;

        self.memory.get(handle)
    }

    pub fn remove(&mut self, key: &K) -> Result<(), MemoryError> {
        let handle = self.index.remove(key).ok_or(MemoryError::InvalidHandle)?;

        self.memory.free(handle)
    }
}
