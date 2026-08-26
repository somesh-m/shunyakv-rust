use std::{cell::RefCell, rc::Rc};

pub struct PooledBuffer {
    buf: Option<Vec<u8>>, // Option so `Drop` can take() it out
    pool: Rc<RefCell<Vec<Vec<u8>>>>,
}

impl std::ops::Deref for PooledBuffer {
    type Target = Vec<u8>;
    fn deref(&self) -> &Vec<u8> {
        self.buf.as_ref().expect("buffer already taken")
    }
}
impl std::ops::DerefMut for PooledBuffer {
    fn deref_mut(&mut self) -> &mut Vec<u8> {
        self.buf.as_mut().expect("buffer already taken")
    }
}

impl Drop for PooledBuffer {
    fn drop(&mut self) {
        if let Some(mut buf) = self.buf.take() {
            buf.clear(); // reset length, keep capacity
            self.pool.borrow_mut().push(buf); // return it to the free list
        }
    }
}

pub struct BufferPool {
    free: Rc<RefCell<Vec<Vec<u8>>>>,
    buffer_capacity: usize, // e.g. 1024 — size new buffers are created with
}

impl BufferPool {
    pub fn new(buffer_capacity: usize) -> Self {
        BufferPool {
            free: Rc::new(RefCell::new(Vec::new())),
            buffer_capacity,
        }
    }

    pub fn checkout(&self) -> PooledBuffer {
        let mut free = self.free.borrow_mut();
        let buf = free.pop().unwrap_or_else(|| vec![0; self.buffer_capacity]);
        PooledBuffer {
            buf: Some(buf),
            pool: Rc::clone(&self.free),
        }
    }
}
