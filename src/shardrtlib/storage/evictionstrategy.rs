pub trait EvictionStrategy<H> {
    fn insert(&mut self, handle: H);

    fn access(&mut self, handle: H);

    fn remove(&mut self, handle: H);

    fn evict(&mut self) -> Option<H>;
}
