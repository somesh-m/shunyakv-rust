use fnv::FnvHasher;
use std::hash::Hasher;

pub fn shard_for_key(key: &str, shard_count: usize) -> usize {
    let mut hasher = FnvHasher::default();
    hasher.write(key.as_bytes());
    hasher.finish() as usize % shard_count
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
}
