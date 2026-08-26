use crossbeam_channel::{Receiver, RecvError, SendError, Sender, bounded};

use crate::cachelib::command::Command;

pub enum ShardMessage {
    Request {
        from_shard: usize,
        request_id: u64,
        command: Command,
    },
    Reply {
        request_id: u64,
        result: String,
    },
}

pub struct ShardEndpoints {
    pub shard_id: usize,
    pub inbound: Receiver<ShardMessage>,
    pub outbound: Vec<Sender<ShardMessage>>,
}

impl ShardEndpoints {
    pub fn shard_id(&self) -> usize {
        self.shard_id
    }

    pub fn send(
        &self,
        destination: usize,
        message: ShardMessage,
    ) -> Result<(), SendError<ShardMessage>> {
        self.outbound[destination].send(message)
    }

    pub fn recv(&self) -> Result<ShardMessage, RecvError> {
        self.inbound.recv()
    }

    pub fn get_inbound_ep(&self) -> Receiver<ShardMessage> {
        return &self.inbound;
    }
}

#[derive(Default)]
pub struct Mesh {
    senders: Vec<Sender<ShardMessage>>,
    receivers: Vec<Option<Receiver<ShardMessage>>>,
    shard_count: usize,
}

impl Mesh {
    pub fn new(shard_count: usize, capacity: usize) -> Self {
        let mut senders = Vec::with_capacity(shard_count);
        let mut receivers = Vec::with_capacity(shard_count);

        for _ in 0..shard_count {
            let (tx, rx) = bounded(capacity);
            senders.push(tx);
            receivers.push(Some(rx));
        }

        Mesh {
            senders,
            receivers,
            shard_count,
        }
    }

    pub fn take_endpoints(&mut self, shard_id: usize) -> ShardEndpoints {
        // for the provided shard id, send the receiver for that shard id and clone of sender for all other shard ids

        assert!(shard_id < self.shard_count, "shard_id out of range");

        let inbound = self.receivers[shard_id]
            .take()
            .expect("endpoints for this shard_id already taken");

        let outbound: Vec<Sender<ShardMessage>> = (0..self.shard_count)
            .map(|id| self.senders[id].clone())
            .collect();
        // outbound[shard_id] is a sender to yourself — harmless to keep,
        // just never used; simplifies indexing (outbound[dest] always works)

        ShardEndpoints {
            shard_id,
            inbound,
            outbound,
        }
    }
}
