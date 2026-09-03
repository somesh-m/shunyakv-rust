use fnv::FnvHasher;
use std::hash::Hasher;

use crate::{cluster::topology::types::KeySlot, configreader::SYSTEM_CONFIG};

pub fn fnv_hash(key: &str) -> u64 {
    let mut hasher = FnvHasher::default();
    hasher.write(key.as_bytes());
    hasher.finish()
}

pub fn shard_for_hash(hash: u64, shard_count: usize) -> usize {
    let key_slot = configured_key_slot();
    shard_for_hash_in_slot(hash as u128, shard_count, key_slot)
}

fn shard_for_hash_in_slot(hash: u128, shard_count: usize, key_slot: &KeySlot) -> usize {
    assert!(shard_count > 0, "shard count must be greater than zero");
    assert!(key_slot.start < key_slot.end, "key slot must not be empty");
    assert!(
        (key_slot.start..key_slot.end).contains(&hash),
        "hash is outside the configured key slot"
    );

    let keyspace_size = key_slot.end - key_slot.start;
    (((hash - key_slot.start) * shard_count as u128) / keyspace_size) as usize
}

pub fn shard_for_key(key: &str, shard_count: usize) -> usize {
    shard_for_hash(fnv_hash(key), shard_count)
}

pub fn key_range_for_shard(shard_id: usize, shard_count: usize) -> (u128, u128) {
    assert!(shard_count > 0, "shard count must be greater than zero");
    assert!(shard_id < shard_count, "shard id out of range");

    let key_slot = configured_key_slot();
    assert!(key_slot.start < key_slot.end, "key slot must not be empty");
    let count = shard_count as u128;
    let keyspace_size = key_slot.end - key_slot.start;
    let range_start = key_slot.start + (shard_id as u128 * keyspace_size).div_ceil(count);
    let range_end = key_slot.start + ((shard_id as u128 + 1) * keyspace_size).div_ceil(count) - 1;

    (range_start, range_end)
}

fn configured_key_slot() -> &'static KeySlot {
    SYSTEM_CONFIG
        .get()
        .expect("system config must be initialized before routing")
        .key_slot
        .as_ref()
        .expect("key slot must be initialized before routing")
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use super::*;

    fn initialize_config() {
        SYSTEM_CONFIG.get_or_init(|| crate::configreader::Config {
            shard_count: 8,
            max_memory: 1,
            host: Ipv4Addr::LOCALHOST,
            port: 4444,
            node_id: None,
            is_cluster: false,
            key_slot: Some(KeySlot::default()),
        });
    }

    #[test]
    fn deterministic_for_same_key() {
        initialize_config();
        assert_eq!(shard_for_key("user:123", 8), shard_for_key("user:123", 8));
    }

    #[test]
    fn always_within_bounds() {
        initialize_config();
        for i in 0..1000 {
            let key = format!("key:{i}");
            assert!(shard_for_key(&key, 8) < 8);
        }
    }

    #[test]
    fn distributes_across_shards() {
        initialize_config();
        use std::collections::HashSet;
        let hit: HashSet<usize> = (0..1000)
            .map(|i| shard_for_key(&format!("key:{i}"), 8))
            .collect();
        // not a rigorous uniformity check, just "doesn't collapse to one shard"
        assert!(hit.len() > 1);
    }

    #[test]
    fn ranges_cover_the_fnv_keyspace_and_match_routing() {
        initialize_config();
        let shard_count = 3;
        let mut previous_end = None;

        for shard_id in 0..shard_count {
            let (start, end) = key_range_for_shard(shard_id, shard_count);
            assert_eq!(shard_for_hash(start as u64, shard_count), shard_id);
            assert_eq!(shard_for_hash(end as u64, shard_count), shard_id);

            if let Some(end) = previous_end {
                assert_eq!(start, end + 1);
            } else {
                assert_eq!(start, 0);
            }
            previous_end = Some(end);
        }

        assert_eq!(previous_end, Some(u64::MAX as u128));
    }

    #[test]
    fn routes_within_configured_key_slot() {
        let key_slot = KeySlot {
            start: 100,
            end: 200,
        };

        assert_eq!(shard_for_hash_in_slot(100, 4, &key_slot), 0);
        assert_eq!(shard_for_hash_in_slot(124, 4, &key_slot), 0);
        assert_eq!(shard_for_hash_in_slot(125, 4, &key_slot), 1);
        assert_eq!(shard_for_hash_in_slot(199, 4, &key_slot), 3);
    }
}
