use std::path::{Path, PathBuf};

use mini_common::error::Result;
use mini_common::types::KeyValue;

use crate::partition::hash_partition;
use crate::worker::io;

pub fn shuffle_write(
    map_output: &[KeyValue],
    num_reduce: u32,
    intermediate_dir: &Path,
    task_id: &str,
) -> Result<Vec<PathBuf>> {
    let mut partitions: Vec<Vec<KeyValue>> = (0..num_reduce).map(|_| Vec::new()).collect();

    for kv in map_output {
        let p = hash_partition(&kv.key, num_reduce)? as usize;
        partitions[p].push(kv.clone());
    }

    let mut paths = Vec::new();
    for (i, partition_data) in partitions.iter().enumerate() {
        let path = intermediate_dir.join(format!("mr-{}-{}", task_id, i));
        io::write_intermediate(&path, partition_data)?;
        paths.push(path);
    }

    Ok(paths)
}

pub fn shuffle_read(intermediate_files: &[PathBuf]) -> Result<Vec<KeyValue>> {
    let mut all_kvs = Vec::new();
    for file in intermediate_files {
        let kvs = io::read_intermediate(file)?;
        all_kvs.extend(kvs);
    }
    all_kvs.sort_by(|a, b| a.key.cmp(&b.key));
    Ok(all_kvs)
}

pub fn group_by_key(sorted_kvs: &[KeyValue]) -> Vec<(Vec<u8>, Vec<Vec<u8>>)> {
    let mut groups: Vec<(Vec<u8>, Vec<Vec<u8>>)> = Vec::new();

    for kv in sorted_kvs {
        if let Some(last) = groups.last_mut() {
            if last.0 == kv.key {
                last.1.push(kv.value.clone());
                continue;
            }
        }
        groups.push((kv.key.clone(), vec![kv.value.clone()]));
    }

    groups
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn test_shuffle_write_creates_partition_files() {
        let dir = TempDir::new().unwrap();
        let data = vec![
            KeyValue::from_str("apple", "1"),
            KeyValue::from_str("banana", "1"),
            KeyValue::from_str("cherry", "1"),
        ];

        let paths = shuffle_write(&data, 2, dir.path(), "task0").unwrap();
        assert_eq!(paths.len(), 2);

        for path in &paths {
            assert!(path.exists());
        }
    }

    #[test]
    fn test_shuffle_write_and_read_roundtrip() {
        let dir = TempDir::new().unwrap();
        let data = vec![
            KeyValue::from_str("a", "1"),
            KeyValue::from_str("b", "1"),
            KeyValue::from_str("a", "1"),
        ];

        let paths = shuffle_write(&data, 2, dir.path(), "t1").unwrap();

        // Read all partitions back
        let result = shuffle_read(&paths).unwrap();
        assert_eq!(result.len(), 3);
        // Result should be sorted by key
        assert!(result.windows(2).all(|w| w[0].key <= w[1].key));
    }

    #[test]
    fn test_shuffle_read_sorted() {
        let dir = TempDir::new().unwrap();
        let data = vec![
            KeyValue::from_str("z", "1"),
            KeyValue::from_str("a", "1"),
            KeyValue::from_str("m", "1"),
        ];

        let paths = shuffle_write(&data, 1, dir.path(), "t2").unwrap();
        let result = shuffle_read(&paths).unwrap();

        assert_eq!(result[0].key, b"a");
        assert_eq!(result[1].key, b"m");
        assert_eq!(result[2].key, b"z");
    }

    #[test]
    fn test_group_by_key_basic() {
        let sorted = vec![
            KeyValue::from_str("a", "1"),
            KeyValue::from_str("a", "1"),
            KeyValue::from_str("b", "1"),
            KeyValue::from_str("c", "1"),
            KeyValue::from_str("c", "1"),
            KeyValue::from_str("c", "1"),
        ];

        let groups = group_by_key(&sorted);
        assert_eq!(groups.len(), 3);
        assert_eq!(groups[0].0, b"a");
        assert_eq!(groups[0].1.len(), 2);
        assert_eq!(groups[1].0, b"b");
        assert_eq!(groups[1].1.len(), 1);
        assert_eq!(groups[2].0, b"c");
        assert_eq!(groups[2].1.len(), 3);
    }

    #[test]
    fn test_group_by_key_empty() {
        let groups = group_by_key(&[]);
        assert!(groups.is_empty());
    }

    #[test]
    fn test_group_by_key_single() {
        let sorted = vec![KeyValue::from_str("only", "val")];
        let groups = group_by_key(&sorted);
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].0, b"only");
        assert_eq!(groups[0].1, vec![b"val".to_vec()]);
    }
}
