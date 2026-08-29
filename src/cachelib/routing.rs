use fnv::FnvHasher;
use std::hash::Hasher;

const FNV_KEYSPACE_SIZE: u128 = u64::MAX as u128 + 1;

pub fn fnv_hash(key: &str) -> u64 {
    let mut hasher = FnvHasher::default();
    hasher.write(key.as_bytes());
    hasher.finish()
}

pub fn shard_for_hash(hash: u64, shard_count: usize) -> usize {
    assert!(shard_count > 0, "shard count must be greater than zero");
    ((hash as u128 * shard_count as u128) / FNV_KEYSPACE_SIZE) as usize
}

pub fn shard_for_key(key: &str, shard_count: usize) -> usize {
    shard_for_hash(fnv_hash(key), shard_count)
}

pub fn key_range_for_shard(shard_id: usize, shard_count: usize) -> (u64, u64) {
    assert!(shard_count > 0, "shard count must be greater than zero");
    assert!(shard_id < shard_count, "shard id out of range");

    let count = shard_count as u128;
    let range_start = (shard_id as u128 * FNV_KEYSPACE_SIZE).div_ceil(count);
    let range_end = ((shard_id as u128 + 1) * FNV_KEYSPACE_SIZE).div_ceil(count) - 1;

    (range_start as u64, range_end as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deterministic_for_same_key() {
        assert_eq!(shard_for_key("user:123", 8), shard_for_key("user:123", 8));
    }

    #[test]
    fn always_within_bounds() {
        for i in 0..1000 {
            let key = format!("key:{i}");
            assert!(shard_for_key(&key, 8) < 8);
        }
    }

    #[test]
    fn distributes_across_shards() {
        use std::collections::HashSet;
        let hit: HashSet<usize> = (0..1000)
            .map(|i| shard_for_key(&format!("key:{i}"), 8))
            .collect();
        // not a rigorous uniformity check, just "doesn't collapse to one shard"
        assert!(hit.len() > 1);
    }

    #[test]
    fn ranges_cover_the_fnv_keyspace_and_match_routing() {
        let shard_count = 3;
        let mut previous_end = None;

        for shard_id in 0..shard_count {
            let (start, end) = key_range_for_shard(shard_id, shard_count);
            assert_eq!(shard_for_hash(start, shard_count), shard_id);
            assert_eq!(shard_for_hash(end, shard_count), shard_id);

            if let Some(end) = previous_end {
                assert_eq!(start, end + 1);
            } else {
                assert_eq!(start, 0);
            }
            previous_end = Some(end);
        }

        assert_eq!(previous_end, Some(u64::MAX));
    }
}
