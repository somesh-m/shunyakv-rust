use std::{cell::RefCell, collections::HashMap, rc::Rc};

use tokio::sync::oneshot;

#[derive(Clone)]
pub struct PendingRequests {
    inner: Rc<RefCell<HashMap<u64, oneshot::Sender<String>>>>,
}

impl PendingRequests {
    pub fn new() -> Self {
        PendingRequests {
            inner: Rc::new(RefCell::new(HashMap::new())),
        }
    }

    pub fn insert(&self, request_id: u64, reply_tx: oneshot::Sender<String>) {
        let previous = self.inner.borrow_mut().insert(request_id, reply_tx);
        debug_assert!(
            previous.is_none(),
            "request_id {request_id} was already pending"
        );
    }

    pub fn take(&self, request_id: u64) -> Option<oneshot::Sender<String>> {
        self.inner.borrow_mut().remove(&request_id)
    }
}
