pub struct ObjectPool<t> {
    slots: Vec<Option<T>>,
    free: Vec<usize>,
}

impl<T> ObjectPool<T> {
    pub fn new(capacity: usize) -> Self {
        let mut slots = Vec::with_capacity(capacity);
        
    }
}
