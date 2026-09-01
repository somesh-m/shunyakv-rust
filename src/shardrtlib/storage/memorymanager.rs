use std::marker::PhantomData;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryError {
    OutOfMemory,
    InvalidHandle,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryStats {
    pub capacity: usize,
    pub used_memory: usize,
    pub memory_limit: usize,
    pub free_slots: usize,
    pub used_slots: usize,
}

pub struct MemoryManager<T, S>
where
    S: MemoryStrategy<T>,
{
    strategy: S,
    marker: PhantomData<T>,
}

pub trait MemoryStrategy<T> {
    type Handle: Copy;

    fn new(capacity: usize) -> Self
    where
        Self: Sized;

    fn allocate(&mut self, value: T) -> Result<Self::Handle, MemoryError>;

    fn get(&self, handle: Self::Handle) -> Option<&T>;

    fn get_mut(&mut self, handle: Self::Handle) -> Option<&mut T>;

    fn free(&mut self, handle: Self::Handle) -> Result<(), MemoryError>;

    fn stats(&self) -> MemoryStats;
}

impl<T, S> MemoryManager<T, S>
where
    S: MemoryStrategy<T>,
{
    pub fn new(strategy: S) -> Self {
        Self {
            strategy,
            marker: PhantomData,
        }
    }

    pub fn allocate(&mut self, value: T) -> Result<S::Handle, MemoryError> {
        self.strategy.allocate(value)
    }

    pub fn get(&self, handle: S::Handle) -> Option<&T> {
        self.strategy.get(handle)
    }

    pub fn free(&mut self, handle: S::Handle) -> Result<(), MemoryError> {
        self.strategy.free(handle)
    }

    pub fn stats(&self) -> MemoryStats {
        self.strategy.stats()
    }

    pub fn get_mut(&mut self, handle: S::Handle) -> Option<&mut T> {
        self.strategy.get_mut(handle)
    }
}
