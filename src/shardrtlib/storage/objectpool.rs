use crate::shardrtlib::storage::memorymanager::{MemoryError, MemoryStats, MemoryStrategy};
use std::mem::size_of;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PoolHandle {
    index: usize,
}

pub struct ObjectPool<T> {
    slots: Vec<Option<T>>,
    free: Vec<usize>,
}

impl<T> ObjectPool<T> {
    pub fn new(capacity: usize) -> Self {
        <Self as MemoryStrategy<T>>::new(capacity)
    }
}

impl<T> MemoryStrategy<T> for ObjectPool<T> {
    type Handle = PoolHandle;

    fn new(capacity: usize) -> Self {
        let mut slots = Vec::with_capacity(capacity);
        slots.resize_with(capacity, || None);

        Self {
            slots,
            free: (0..capacity).rev().collect(),
        }
    }

    fn allocate(&mut self, value: T) -> Result<Self::Handle, MemoryError> {
        let index = self.free.pop().ok_or(MemoryError::OutOfMemory)?;

        self.slots[index] = Some(value);

        Ok(PoolHandle { index })
    }

    fn get(&self, handle: PoolHandle) -> Option<&T> {
        self.slots.get(handle.index)?.as_ref()
    }

    fn get_mut(&mut self, handle: PoolHandle) -> Option<&mut T> {
        self.slots.get_mut(handle.index)?.as_mut()
    }

    fn free(&mut self, handle: PoolHandle) -> Result<(), MemoryError> {
        let slot = self
            .slots
            .get_mut(handle.index)
            .ok_or(MemoryError::InvalidHandle)?;

        if slot.take().is_none() {
            return Err(MemoryError::InvalidHandle);
        }

        self.free.push(handle.index);

        Ok(())
    }

    fn stats(&self) -> MemoryStats {
        let used_slots = self.slots.len() - self.free.len();
        let slot_size = size_of::<T>();
        MemoryStats {
            capacity: self.slots.len(),
            used_memory: used_slots.saturating_mul(slot_size),
            memory_limit: self.slots.len().saturating_mul(slot_size),
            free_slots: self.free.len(),
            used_slots,
        }
    }
}
