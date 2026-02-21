/// Test module for `run_mapreduce_wordcount` helper function.
///
/// Coverage:
/// - Single file word count (happy path)
/// - Multiple files with combined counts
/// - Empty file edge case
/// - Large input stress test
mod common;

use std::collections::HashMap;

use mini_examples::run_mapreduce_wordcount;
use tempfile::TempDir;

// ==================== Happy Path ====================

#[test]
fn test_mapreduce_wordcount_single_file() {
    // Given: A single input file containing "hello world\nhello rust\n"
    let dir = TempDir::new().expect("failed to create temp dir");
    let input = common::write_input_file(&dir, "input.txt", "hello world\nhello rust\n");
    let output_dir = dir.path().join("output");
    std::fs::create_dir(&output_dir).expect("failed to create output dir");

    // When: run_mapreduce_wordcount is called with the single file
    let result = run_mapreduce_wordcount(vec![input], 1, &output_dir)
        .expect("run_mapreduce_wordcount failed");

    // Then: Word counts are hello=2, world=1, rust=1
    let mut expected = HashMap::new();
    expected.insert("hello".to_string(), 2u32);
    expected.insert("world".to_string(), 1u32);
    expected.insert("rust".to_string(), 1u32);

    assert_eq!(result.len(), expected.len(), "unexpected number of distinct words");
    for (word, count) in &expected {
        assert_eq!(
            result.get(word),
            Some(count),
            "count mismatch for word '{word}'"
        );
    }
}

// ==================== Multiple Files ====================

#[test]
fn test_mapreduce_wordcount_multiple_files() {
    // Given: Two input files with overlapping words
    //   file1: "hello world\nhello rust\n"        -> hello=2, world=1, rust=1
    //   file2: "world rust rust\nhello world\n"   -> hello=1, world=2, rust=2
    //   combined: hello=3, world=3, rust=3
    let dir = TempDir::new().expect("failed to create temp dir");
    let input1 = common::write_input_file(&dir, "input1.txt", "hello world\nhello rust\n");
    let input2 = common::write_input_file(&dir, "input2.txt", "world rust rust\nhello world\n");
    let output_dir = dir.path().join("output");
    std::fs::create_dir(&output_dir).expect("failed to create output dir");

    // When: run_mapreduce_wordcount is called with both files and 2 reduce partitions
    let result = run_mapreduce_wordcount(vec![input1, input2], 2, &output_dir)
        .expect("run_mapreduce_wordcount failed");

    // Then: Combined word counts are hello=3, world=3, rust=3
    assert_eq!(
        result.get("hello"),
        Some(&3u32),
        "expected hello=3"
    );
    assert_eq!(
        result.get("world"),
        Some(&3u32),
        "expected world=3"
    );
    assert_eq!(
        result.get("rust"),
        Some(&3u32),
        "expected rust=3"
    );
    assert_eq!(result.len(), 3, "expected exactly 3 distinct words");
}

// ==================== Edge Cases ====================

#[test]
fn test_mapreduce_wordcount_empty_file() {
    // Given: A single empty input file
    let dir = TempDir::new().expect("failed to create temp dir");
    let input = common::write_input_file(&dir, "empty.txt", "");
    let output_dir = dir.path().join("output");
    std::fs::create_dir(&output_dir).expect("failed to create output dir");

    // When: run_mapreduce_wordcount is called with the empty file
    let result = run_mapreduce_wordcount(vec![input], 1, &output_dir)
        .expect("run_mapreduce_wordcount failed");

    // Then: Result is an empty HashMap (no words to count)
    assert!(
        result.is_empty(),
        "expected empty HashMap for empty input, got {result:?}"
    );
}

// ==================== Stress / Large Input ====================

#[test]
fn test_mapreduce_wordcount_large_input() {
    // Given: A file with 1000 lines, each containing "alpha beta gamma"
    //   Expected: alpha=1000, beta=1000, gamma=1000
    let dir = TempDir::new().expect("failed to create temp dir");
    let mut content = String::new();
    for _ in 0..1000 {
        content.push_str("alpha beta gamma\n");
    }
    let input = common::write_input_file(&dir, "large.txt", &content);
    let output_dir = dir.path().join("output");
    std::fs::create_dir(&output_dir).expect("failed to create output dir");

    // When: run_mapreduce_wordcount is called with the large file and 3 reduce partitions
    let result = run_mapreduce_wordcount(vec![input], 3, &output_dir)
        .expect("run_mapreduce_wordcount failed");

    // Then: Each word appears exactly 1000 times
    assert_eq!(result.len(), 3, "expected exactly 3 distinct words");
    assert_eq!(
        result.get("alpha"),
        Some(&1000u32),
        "expected alpha=1000"
    );
    assert_eq!(
        result.get("beta"),
        Some(&1000u32),
        "expected beta=1000"
    );
    assert_eq!(
        result.get("gamma"),
        Some(&1000u32),
        "expected gamma=1000"
    );
}