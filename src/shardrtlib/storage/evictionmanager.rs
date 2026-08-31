use std::marker::PhantomData;

use crate::shardrtlib::storage::evictionstrategy::EvictionStrategy;

pub struct EvictionManager<H, E>
where
    E: EvictionStrategy<H>,
{
    strategy: E,
    marker: PhantomData<fn(H)>,
}

impl<H, E> EvictionManager<H, E>
where
    E: EvictionStrategy<H>,
{
    pub fn new(strategy: E) -> Self {
        Self {
            strategy,
            marker: PhantomData,
        }
    }

    pub fn insert(&mut self, handle: H) {
        self.strategy.insert(handle);
    }

    pub fn access(&mut self, handle: H) {
        self.strategy.access(handle);
    }

    pub fn remove(&mut self, handle: H) {
        self.strategy.remove(handle);
    }

    pub fn evict(&mut self) -> Option<H> {
        self.strategy.evict()
    }
}
