use tokio::sync::mpsc::{self, Receiver, Sender};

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

    pub async fn send(&self, destination: usize, message: ShardMessage) {
        self.outbound[destination].send(message).await;
    }

    pub async fn recv(&mut self) {
        self.inbound.recv().await;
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
            let (tx, rx) = mpsc::channel(capacity);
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

        ShardEndpoints {
            shard_id,
            inbound,
            outbound,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cachelib::command::{CommandKind, Ownership};

    fn get_command(key: &str) -> Command {
        Command {
            kind: CommandKind::Get,
            key: Some(key.to_owned()),
            args: Vec::new(),
            ownership: Ownership::Local,
        }
    }

    #[tokio::test]
    async fn routes_request_to_destination_shard() {
        let mut mesh = Mesh::new(2, 1);
        let source = mesh.take_endpoints(0);
        let mut destination = mesh.take_endpoints(1);

        source
            .send(
                1,
                ShardMessage::Request {
                    from_shard: 0,
                    request_id: 42,
                    command: get_command("key"),
                },
            )
            .await;

        let message = destination.inbound.recv().await.unwrap();
        match message {
            ShardMessage::Request {
                from_shard,
                request_id,
                command,
            } => {
                assert_eq!(from_shard, 0);
                assert_eq!(request_id, 42);
                assert_eq!(command.key.as_deref(), Some("key"));
                assert!(matches!(command.kind, CommandKind::Get));
            }
            ShardMessage::Reply { .. } => panic!("expected a request"),
        }
    }

    #[tokio::test]
    async fn routes_reply_to_destination_shard() {
        let mut mesh = Mesh::new(2, 1);
        let mut requester = mesh.take_endpoints(0);
        let owner = mesh.take_endpoints(1);

        owner
            .send(
                0,
                ShardMessage::Reply {
                    request_id: 7,
                    result: "value".to_owned(),
                },
            )
            .await;

        let message = requester.inbound.recv().await.unwrap();
        match message {
            ShardMessage::Reply { request_id, result } => {
                assert_eq!(request_id, 7);
                assert_eq!(result, "value");
            }
            ShardMessage::Request { .. } => panic!("expected a reply"),
        }
    }

    #[tokio::test]
    async fn endpoint_metadata_matches_its_shard() {
        let mut mesh = Mesh::new(3, 1);
        let endpoint = mesh.take_endpoints(2);

        assert_eq!(endpoint.shard_id(), 2);
        assert_eq!(endpoint.outbound.len(), 3);
    }

    #[tokio::test]
    #[should_panic(expected = "endpoints for this shard_id already taken")]
    async fn cannot_take_same_endpoint_twice() {
        let mut mesh = Mesh::new(1, 1);
        let _ = mesh.take_endpoints(0);
        let _ = mesh.take_endpoints(0);
    }

    #[tokio::test]
    #[should_panic(expected = "shard_id out of range")]
    async fn rejects_out_of_range_shard_id() {
        let mut mesh = Mesh::new(1, 1);
        let _ = mesh.take_endpoints(1);
    }
}
