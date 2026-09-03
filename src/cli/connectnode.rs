use std::net::SocketAddr;

use tokio::io;
use tokio_uring::net::TcpStream;

use crate::PeerNode;
use shard_rt::{cluster::topology::types::KeySlot, nwlib::resp};

async fn connect_to_peer(addr: SocketAddr) -> io::Result<TcpStream> {
    TcpStream::connect(addr).await
}

async fn connect_to_all(addresses: &[SocketAddr]) -> io::Result<Vec<TcpStream>> {
    let connections: Vec<_> = addresses
        .iter()
        .map(|&addr| tokio_uring::spawn(connect_to_peer(addr)))
        .collect();

    let mut streams = Vec::with_capacity(connections.len());
    for connection in connections {
        let stream = connection.await.map_err(io::Error::other)??;
        streams.push(stream);
    }

    Ok(streams)
}

async fn read_response(stream: &TcpStream) -> io::Result<Vec<String>> {
    let mut response = Vec::with_capacity(16);
    let mut buffer = vec![0; 16];

    loop {
        let (result, returned_buffer) = stream.read(buffer).await;
        buffer = returned_buffer;
        let bytes_read = result?;
        if bytes_read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "connection closed before receiving a response",
            ));
        }
        response.extend_from_slice(&buffer[..bytes_read]);

        match resp::decode_keywords(&response) {
            Ok(Some((reply, _))) => return Ok(reply),
            Ok(None) => {}
            Err(error) => return Err(io::Error::new(io::ErrorKind::InvalidData, error)),
        }
    }
}

async fn send_command<B>(stream: &TcpStream, arguments: &[B]) -> io::Result<Vec<String>>
where
    B: AsRef<[u8]>,
{
    let command = resp::encode_command(arguments)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    let (result, _) = stream.write_all(command).await;
    result?;
    read_response(stream).await
}

pub(super) async fn verify_node(addresses: Vec<SocketAddr>) -> io::Result<Vec<PeerNode>> {
    let streams = connect_to_all(&addresses).await?;
    let checks: Vec<_> = streams
        .into_iter()
        .zip(addresses)
        .map(|(stream, addr)| {
            tokio_uring::spawn(async move {
                let response =
                    send_command(&stream, &[b"INFO".as_slice(), b"SYSTEM".as_slice()]).await?;
                let system_info = response.first().ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "empty INFO SYSTEM response")
                })?;
                let system_info = json::parse(system_info)
                    .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
                let max_memory = system_info["max_memory"].as_usize().ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "INFO SYSTEM response is missing max_memory",
                    )
                })?;
                let shard_count = system_info["shard_count"].as_usize().ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "INFO SYSTEM response is missing shard_count",
                    )
                })?;

                if send_command(&stream, &[b"PING"]).await? == ["PONG"] {
                    Ok(PeerNode {
                        addr,
                        max_memory,
                        shard_count,
                        key_slot: KeySlot::default(),
                    })
                } else {
                    Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "peer did not respond with Pong",
                    ))
                }
            })
        })
        .collect();

    let mut peers = Vec::with_capacity(checks.len());
    for check in checks {
        peers.push(check.await.map_err(io::Error::other)??);
    }
    Ok(partition_cluster(peers))
}

pub fn partition_cluster(mut nodes: Vec<PeerNode>) -> Vec<PeerNode> {
    assert!(!nodes.is_empty(), "need at least one node");
    for n in &nodes {
        assert!(n.shard_count > 0, "node {} has zero shards", n.addr);
    }

    let full_range = KeySlot {
        start: 0,
        end: u64::MAX as u128,
    };

    // Node weight = capacity contributed = per-shard memory * number of shards.
    let node_weights: Vec<u128> = nodes
        .iter()
        .map(|n| n.max_memory as u128 * n.shard_count as u128)
        .collect();

    let node_ranges = partition_by_weight(full_range, &node_weights);

    for (node, range) in nodes.iter_mut().zip(node_ranges) {
        node.key_slot = range;
    }

    nodes
}

/// Generic weighted partitioner: splits `range` into `weights.len()`
/// contiguous sub-ranges proportional to each weight.
///
/// Overflow-safe: computes `quotient = range_width / total_weight` once,
/// then `boundary = quotient * cumulative_weight`, so the multiply never
/// exceeds `range_width`. The last piece absorbs the integer-division
/// remainder so the final boundary always lands exactly on `range.end`.
fn partition_by_weight(range: KeySlot, weights: &[u128]) -> Vec<KeySlot> {
    assert!(!weights.is_empty(), "need at least one weight");
    let total_weight: u128 = weights.iter().sum();
    assert!(total_weight > 0, "total weight must be non-zero");

    let width = range.width();
    let quotient = width / total_weight;

    let mut out = Vec::with_capacity(weights.len());
    let mut cumulative_weight: u128 = 0;
    let mut next_start = range.start;

    for (i, &w) in weights.iter().enumerate() {
        cumulative_weight += w;
        let is_last = i == weights.len() - 1;

        let start = next_start;
        let end = if is_last {
            range.end
        } else {
            let offset = quotient * cumulative_weight; // width consumed so far
            range.start + offset - 1
        };

        out.push(KeySlot { start, end });
        next_start = end + 1;
    }

    out
}

#[cfg(test)]
mod tests {
    use std::{
        io::{Read, Write},
        net::TcpListener,
        thread,
        time::Duration,
    };

    use super::*;

    #[test]
    fn read_response_decodes_fragmented_pong() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream.write_all(b"$4\r\nPO").unwrap();
            thread::sleep(Duration::from_millis(10));
            stream.write_all(b"NG\r\n").unwrap();
        });

        let response = tokio_uring::start(async move {
            let stream = TcpStream::connect(address).await?;
            read_response(&stream).await
        })
        .unwrap();

        server.join().unwrap();
        assert_eq!(response, ["PONG"]);
    }

    #[test]
    fn verify_node_stores_system_info_in_peer() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();

            let mut info_command = [0; 26];
            stream.read_exact(&mut info_command).unwrap();
            assert_eq!(&info_command, b"*2\r\n$4\r\nINFO\r\n$6\r\nSYSTEM\r\n");

            let system_info = r#"{"shard_count":4,"max_memory":1048576}"#;
            write!(stream, "${}\r\n{}\r\n", system_info.len(), system_info).unwrap();

            let mut ping_command = [0; 14];
            stream.read_exact(&mut ping_command).unwrap();
            assert_eq!(&ping_command, b"*1\r\n$4\r\nPING\r\n");
            stream.write_all(b"$4\r\nPONG\r\n").unwrap();
        });

        let peers = tokio_uring::start(async move { verify_node(vec![address]).await }).unwrap();

        server.join().unwrap();
        assert_eq!(peers[0].addr, address);
        assert_eq!(peers[0].max_memory, 1_048_576);
        assert_eq!(peers[0].shard_count, 4);
    }
}
