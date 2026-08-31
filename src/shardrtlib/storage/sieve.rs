use std::{collections::HashMap, hash::Hash};

use crate::shardrtlib::storage::evictionstrategy::EvictionStrategy;

#[derive(Debug, Clone, Copy)]
pub struct SieveNode<H> {
    handle: H,
    visited: bool,

    prev: Option<usize>,
    next: Option<usize>,
}

pub struct Sieve<H> {
    nodes: Vec<Option<SieveNode<H>>>,
    free_nodes: Vec<usize>,

    lookup: HashMap<H, usize>,

    head: Option<usize>,
    tail: Option<usize>,
    hand: Option<usize>,
}

impl<H> Sieve<H>
where
    H: Copy + Eq + Hash,
{
    pub fn new(capacity: usize) -> Self {
        Self {
            nodes: Vec::with_capacity(capacity),
            free_nodes: Vec::new(),
            lookup: HashMap::with_capacity(capacity),

            head: None,
            tail: None,
            hand: None,
        }
    }

    fn insert_node(&mut self, handle: H) {
        let node_id = if let Some(id) = self.free_nodes.pop() {
            self.nodes[id] = Some(SieveNode {
                handle,
                visited: false,
                prev: None,
                next: self.head,
            });

            id
        } else {
            let id = self.nodes.len();

            self.nodes.push(Some(SieveNode {
                handle,
                visited: false,
                prev: None,
                next: self.head,
            }));

            id
        };

        if let Some(old_head) = self.head {
            self.nodes[old_head].as_mut().unwrap().prev = Some(node_id);
        }

        self.head = Some(node_id);

        if self.tail.is_none() {
            self.tail = Some(node_id);
            self.hand = Some(node_id);
        }

        self.lookup.insert(handle, node_id);
    }

    fn access_node(&mut self, handle: H) {
        let Some(&node_id) = self.lookup.get(&handle) else {
            return;
        };

        if let Some(node) = self.nodes[node_id].as_mut() {
            node.visited = true;
        }
    }

    fn remove_node(&mut self, handle: H) {
        let Some(node_id) = self.lookup.remove(&handle) else {
            return;
        };
        let Some(node) = self.nodes[node_id].take() else {
            return;
        };

        if let Some(prev) = node.prev {
            self.nodes[prev].as_mut().unwrap().next = node.next;
        } else {
            self.head = node.next;
        }

        if let Some(next) = node.next {
            self.nodes[next].as_mut().unwrap().prev = node.prev;
        } else {
            self.tail = node.prev;
        }

        if self.hand == Some(node_id) {
            self.hand = node.prev.or(self.tail);
        }

        self.free_nodes.push(node_id);
    }

    fn find_victim(&mut self) -> Option<H> {
        loop {
            let node_id = self.hand.or(self.tail)?;

            let node = self.nodes[node_id].as_mut()?;

            if node.visited {
                node.visited = false;

                self.hand = node.prev.or(self.tail);

                continue;
            }

            return Some(node.handle);
        }
    }
}

impl<H> EvictionStrategy<H> for Sieve<H>
where
    H: Copy + Eq + Hash,
{
    fn insert(&mut self, handle: H) {
        self.insert_node(handle);
    }

    fn access(&mut self, handle: H) {
        self.access_node(handle);
    }

    fn remove(&mut self, handle: H) {
        self.remove_node(handle);
    }

    fn evict(&mut self) -> Option<H> {
        let victim = self.find_victim()?;

        self.remove_node(victim);

        Some(victim)
    }
}
