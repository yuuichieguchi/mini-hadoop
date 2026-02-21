use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

pub fn hash_partition(key: &[u8], num_partitions: u32) -> u32 {
    let mut hasher = DefaultHasher::new();
    key.hash(&mut hasher);
    (hasher.finish() % num_partitions as u64) as u32
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hash_partition_deterministic() {
        let key = b"hello";
        let p1 = hash_partition(key, 10);
        let p2 = hash_partition(key, 10);
        assert_eq!(p1, p2);
    }

    #[test]
    fn test_hash_partition_within_range() {
        let keys = vec![b"a".as_slice(), b"b", b"c", b"hello", b"world"];
        for key in keys {
            let partition = hash_partition(key, 5);
            assert!(partition < 5, "Partition {} out of range for key {:?}", partition, key);
        }
    }

    #[test]
    fn test_hash_partition_distributes() {
        let num_partitions = 3;
        let mut counts = vec![0u32; num_partitions as usize];
        for i in 0..100 {
            let key = format!("key-{}", i);
            let p = hash_partition(key.as_bytes(), num_partitions);
            counts[p as usize] += 1;
        }
        for count in &counts {
            assert!(*count > 0, "At least one partition should have entries");
        }
    }

    #[test]
    fn test_hash_partition_single_partition() {
        let partition = hash_partition(b"anything", 1);
        assert_eq!(partition, 0);
    }
}
