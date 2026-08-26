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

    pub fn entry(&mut self, key: K) -> Entry<'_, K, H> {
        self.index.entry(key)
    }
}
