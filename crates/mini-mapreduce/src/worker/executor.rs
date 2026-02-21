use std::path::{Path, PathBuf};

use mini_common::error::Result;

use crate::job::{Mapper, Reducer};
use crate::worker::io;
use crate::worker::shuffle;

pub fn execute_map(
    mapper: &dyn Mapper,
    input_file: &Path,
    offset: u64,
    length: u64,
    num_reduce: u32,
    intermediate_dir: &Path,
    task_id: &str,
) -> Result<Vec<PathBuf>> {
    let input_pairs = io::read_input_split(input_file, offset, length)?;

    let mut all_output = Vec::new();
    for (key, value) in &input_pairs {
        let kvs = mapper.map(key, value);
        all_output.extend(kvs);
    }

    let paths = shuffle::shuffle_write(&all_output, num_reduce, intermediate_dir, task_id)?;
    Ok(paths)
}

pub fn execute_reduce(
    reducer: &dyn Reducer,
    intermediate_files: &[PathBuf],
    output_path: &Path,
) -> Result<()> {
    let sorted_kvs = shuffle::shuffle_read(intermediate_files)?;
    let groups = shuffle::group_by_key(&sorted_kvs);

    let mut output_data = Vec::new();
    for (key, values) in &groups {
        let value_refs: Vec<&[u8]> = values.iter().map(|v| v.as_slice()).collect();
        let results = reducer.reduce(key, value_refs);
        for result in results {
            output_data.push((key.clone(), result));
        }
    }

    io::write_output(output_path, &output_data)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::word_count::{WordCountMapper, WordCountReducer};
    use std::fs;
    use tempfile::TempDir;

    #[test]
    fn test_execute_map_produces_intermediate_files() {
        let dir = TempDir::new().unwrap();
        let input = dir.path().join("input.txt");
        fs::write(&input, "hello world\nhello rust\n").unwrap();

        let intermediate_dir = dir.path().join("intermediate");
        fs::create_dir(&intermediate_dir).unwrap();

        let mapper = WordCountMapper;
        let paths = execute_map(&mapper, &input, 0, 0, 2, &intermediate_dir, "t1").unwrap();

        assert_eq!(paths.len(), 2);
        for path in &paths {
            assert!(path.exists());
        }
    }

    #[test]
    fn test_execute_map_and_reduce_word_count() {
        let dir = TempDir::new().unwrap();
        let input = dir.path().join("input.txt");
        fs::write(&input, "hello world\nhello rust\nworld rust rust\n").unwrap();

        let intermediate_dir = dir.path().join("intermediate");
        fs::create_dir(&intermediate_dir).unwrap();

        // Map phase
        let mapper = WordCountMapper;
        let intermediate_paths =
            execute_map(&mapper, &input, 0, 0, 1, &intermediate_dir, "t1").unwrap();

        // Reduce phase (single partition)
        let output_path = dir.path().join("output.txt");
        let reducer = WordCountReducer;
        execute_reduce(&reducer, &intermediate_paths, &output_path).unwrap();

        // Verify output
        let output = io::read_output(&output_path).unwrap();
        let mut counts: std::collections::HashMap<String, String> =
            std::collections::HashMap::new();
        for (k, v) in &output {
            counts.insert(
                String::from_utf8_lossy(k).to_string(),
                String::from_utf8_lossy(v).to_string(),
            );
        }

        assert_eq!(counts.get("hello"), Some(&"2".to_string()));
        assert_eq!(counts.get("world"), Some(&"2".to_string()));
        assert_eq!(counts.get("rust"), Some(&"3".to_string()));
    }

    #[test]
    fn test_execute_map_and_reduce_with_multiple_partitions() {
        let dir = TempDir::new().unwrap();
        let input = dir.path().join("input.txt");
        fs::write(&input, "a b c\na b\na\n").unwrap();

        let intermediate_dir = dir.path().join("intermediate");
        fs::create_dir(&intermediate_dir).unwrap();

        // Map with 3 partitions
        let mapper = WordCountMapper;
        let paths = execute_map(&mapper, &input, 0, 0, 3, &intermediate_dir, "t1").unwrap();
        assert_eq!(paths.len(), 3);

        // Reduce each partition separately, collect results
        let reducer = WordCountReducer;
        let mut all_counts: std::collections::HashMap<String, u32> =
            std::collections::HashMap::new();

        for (i, partition_paths) in paths.iter().enumerate() {
            let output_path = dir.path().join(format!("output-{}.txt", i));
            execute_reduce(&reducer, &[partition_paths.clone()], &output_path).unwrap();

            let output = io::read_output(&output_path).unwrap();
            for (k, v) in &output {
                let key = String::from_utf8_lossy(k).to_string();
                let count: u32 = String::from_utf8_lossy(v).parse().unwrap();
                *all_counts.entry(key).or_insert(0) += count;
            }
        }

        assert_eq!(all_counts.get("a"), Some(&3));
        assert_eq!(all_counts.get("b"), Some(&2));
        assert_eq!(all_counts.get("c"), Some(&1));
    }

    #[test]
    fn test_execute_map_empty_input() {
        let dir = TempDir::new().unwrap();
        let input = dir.path().join("empty.txt");
        fs::write(&input, "").unwrap();

        let intermediate_dir = dir.path().join("intermediate");
        fs::create_dir(&intermediate_dir).unwrap();

        let mapper = WordCountMapper;
        let paths = execute_map(&mapper, &input, 0, 0, 2, &intermediate_dir, "t1").unwrap();
        assert_eq!(paths.len(), 2);

        // Each partition file should be empty (deserializes to empty vec)
        for path in &paths {
            let kvs = io::read_intermediate(path).unwrap();
            assert!(kvs.is_empty());
        }
    }
}
