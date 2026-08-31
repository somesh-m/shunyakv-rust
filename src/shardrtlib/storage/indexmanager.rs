use std::{
    collections::{HashMap, hash_map::Entry},
    hash::Hash,
};

pub struct IndexManager<K, H> {
    index: HashMap<K, H>,
}

impl<K, H> IndexManager<K, H>
where
    K: Eq + Hash,
    H: Copy,
{
    pub fn new() -> Self {
        Self {
            index: HashMap::new(),
        }
    }

    pub fn insert(&mut self, key: K, handle: H) -> Option<H> {
        self.index.insert(key, handle)
    }

    pub fn get(&self, key: &K) -> Option<H> {
        self.index.get(key).copied()
    }

    pub fn remove(&mut self, key: &K) -> Option<H> {
        self.index.remove(key)
    }

    pub fn remove_handle(&mut self, handle: H) -> bool
    where
        H: PartialEq,
    {
        let original_len = self.index.len();
        self.index
            .retain(|_, stored_handle| *stored_handle != handle);
        self.index.len() != original_len
    }

    pub fn entry(&mut self, key: K) -> Entry<'_, K, H> {
        self.index.entry(key)
    }
}
