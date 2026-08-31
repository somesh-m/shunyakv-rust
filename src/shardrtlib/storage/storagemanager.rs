use std::hash::Hash;

use crate::shardrtlib::storage::{
    evictionmanager::EvictionManager,
    evictionstrategy::EvictionStrategy,
    indexmanager::IndexManager,
    memorymanager::{MemoryError, MemoryManager, MemoryStats, MemoryStrategy},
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

/*
K: Key Type
T: Stored Value type
M: Memory strategy
*/
pub struct StorageManager<K, T, M, E>
where
    M: MemoryStrategy<T>,
    E: EvictionStrategy<M::Handle>,
{
    memory: MemoryManager<T, M>,
    index: IndexManager<K, M::Handle>,
    eviction: EvictionManager<M::Handle, E>,
}

impl<K, T, M, E> StorageManager<K, T, M, E>
where
    K: Eq + Hash,
    M: MemoryStrategy<T>,
    M::Handle: Eq,
    E: EvictionStrategy<M::Handle>,
{
    pub fn new(memory: MemoryManager<T, M>, eviction: EvictionManager<M::Handle, E>) -> Self {
        Self {
            memory,
            index: IndexManager::new(),
            eviction,
        }
    }
    pub fn upsert(&mut self, key: K, value: T) -> Result<(), StorageError> {
        if let Some(handle) = self.index.get(&key) {
            let existing = self
                .memory
                .get_mut(handle)
                .ok_or(StorageError::InvalidHandle)?;

            *existing = value;
            self.eviction.access(handle);
            return Ok(());
        }

        if self.memory.stats().free_slots == 0 {
            let victim = self
                .eviction
                .evict()
                .ok_or(StorageError::Memory(MemoryError::OutOfMemory))?;

            if !self.index.remove_handle(victim) {
                return Err(StorageError::InvalidHandle);
            }
            self.memory.free(victim)?;
        }

        let handle = self.memory.allocate(value)?;

        self.index.insert(key, handle);
        self.eviction.insert(handle);

        Ok(())
    }

    pub fn get(&mut self, key: &K) -> Option<&T> {
        let handle = self.index.get(key)?;

        self.eviction.access(handle);
        self.memory.get(handle)
    }

    pub fn remove(&mut self, key: &K) -> Result<(), MemoryError> {
        let handle = self.index.remove(key).ok_or(MemoryError::InvalidHandle)?;

        self.eviction.remove(handle);
        self.memory.free(handle)
    }

    pub fn stats(&self) -> MemoryStats {
        self.memory.stats()
    }
}

#[cfg(test)]
mod tests {
    use super::StorageManager;
    use crate::shardrtlib::storage::{
        evictionmanager::EvictionManager,
        memorymanager::MemoryManager,
        objectpool::{ObjectPool, PoolHandle},
        sieve::Sieve,
    };

    #[test]
    fn evicts_an_unvisited_entry_when_storage_is_full() {
        let memory = MemoryManager::new(ObjectPool::<String>::new(2));
        let eviction = EvictionManager::new(Sieve::<PoolHandle>::new(2));
        let mut storage = StorageManager::new(memory, eviction);

        assert!(storage.upsert("a", "one".to_string()).is_ok());
        assert!(storage.upsert("b", "two".to_string()).is_ok());
        assert_eq!(storage.get(&"a").map(String::as_str), Some("one"));

        assert!(storage.upsert("c", "three".to_string()).is_ok());

        assert_eq!(storage.get(&"a").map(String::as_str), Some("one"));
        assert_eq!(storage.get(&"b"), None);
        assert_eq!(storage.get(&"c").map(String::as_str), Some("three"));
    }
}
