/// Test module for `run_spark_wordcount` and `run_benchmark` helper functions.
///
/// Coverage:
/// - Spark word count: single file happy path
/// - Spark word count: empty file edge case
/// - Cross-engine consistency: MapReduce vs Spark results match
/// - Benchmark execution: valid durations
/// - Benchmark results consistency: both engines agree on counts
mod common;

use std::collections::HashMap;

use mini_examples::{run_benchmark, run_mapreduce_wordcount, run_spark_wordcount, BenchmarkResult};
use tempfile::TempDir;

// ==================== Happy Path: Spark Word Count ====================

#[test]
fn test_spark_wordcount_single_file() {
    // Given: A single input file containing "hello world\nhello rust\n"
    let dir = TempDir::new().expect("failed to create temp dir");
    let input = common::write_input_file(&dir, "input.txt", "hello world\nhello rust\n");

    // When: run_spark_wordcount is called with the file and 2 partitions
    let result = run_spark_wordcount(input.as_path(), 2)
        .expect("run_spark_wordcount failed");

    // Then: Word counts are hello=2, world=1, rust=1
    let mut expected = HashMap::new();
    expected.insert("hello".to_string(), 2i32);
    expected.insert("world".to_string(), 1i32);
    expected.insert("rust".to_string(), 1i32);

    assert_eq!(
        result.len(),
        expected.len(),
        "unexpected number of distinct words: got {result:?}"
    );
    for (word, count) in &expected {
        assert_eq!(
            result.get(word),
            Some(count),
            "count mismatch for word '{word}'"
        );
    }
}

// ==================== Edge Cases: Spark Word Count ====================

#[test]
fn test_spark_wordcount_empty_file() {
    // Given: A single empty input file
    let dir = TempDir::new().expect("failed to create temp dir");
    let input = common::write_input_file(&dir, "empty.txt", "");

    // When: run_spark_wordcount is called with the empty file
    let result = run_spark_wordcount(input.as_path(), 1)
        .expect("run_spark_wordcount failed");

    // Then: Result is an empty HashMap (no words to count)
    assert!(
        result.is_empty(),
        "expected empty HashMap for empty input, got {result:?}"
    );
}

// ==================== Cross-Engine Consistency ====================

#[test]
fn test_mapreduce_and_spark_results_match() {
    // Given: A single input file with known content
    let dir = TempDir::new().expect("failed to create temp dir");
    let input = common::write_input_file(&dir, "input.txt", "hello world\nhello rust\nworld world\n");
    let output_dir = dir.path().join("mr_output");
    std::fs::create_dir(&output_dir).expect("failed to create output dir");

    // When: Both engines process the same input
    let mr_result = run_mapreduce_wordcount(vec![input.clone()], 1, &output_dir)
        .expect("run_mapreduce_wordcount failed");
    let spark_result = run_spark_wordcount(input.as_path(), 2)
        .expect("run_spark_wordcount failed");

    // Then: Both engines produce the same word counts
    //   (MapReduce returns u32, Spark returns i32 — convert for comparison)
    assert_eq!(
        mr_result.len(),
        spark_result.len(),
        "different number of distinct words: mr={mr_result:?}, spark={spark_result:?}"
    );
    for (word, mr_count) in &mr_result {
        let spark_count = spark_result
            .get(word)
            .unwrap_or_else(|| panic!("word '{word}' missing from Spark result"));
        assert_eq!(
            *mr_count as i32, *spark_count,
            "count mismatch for word '{word}': mr={mr_count}, spark={spark_count}"
        );
    }
}

// ==================== Benchmark: Execution ====================

#[test]
fn test_benchmark_runs() {
    // Given: A single input file with some content
    let dir = TempDir::new().expect("failed to create temp dir");
    let input = common::write_input_file(&dir, "input.txt", "foo bar baz\nfoo bar\nfoo\n");

    // When: run_benchmark is called
    let bench: BenchmarkResult = run_benchmark(input.as_path(), 2)
        .expect("run_benchmark failed");

    // Then: Both durations are positive (non-zero)
    assert!(
        !bench.mapreduce_duration.is_zero(),
        "mapreduce_duration should be > 0, got {:?}",
        bench.mapreduce_duration
    );
    assert!(
        !bench.spark_duration.is_zero(),
        "spark_duration should be > 0, got {:?}",
        bench.spark_duration
    );
}

// ==================== Benchmark: Results Consistency ====================

#[test]
fn test_benchmark_results_match() {
    // Given: A single input file with known content
    let dir = TempDir::new().expect("failed to create temp dir");
    let input = common::write_input_file(&dir, "input.txt", "alpha beta\nalpha gamma\nbeta beta\n");

    // When: run_benchmark is called
    let bench: BenchmarkResult = run_benchmark(input.as_path(), 2)
        .expect("run_benchmark failed");

    // Then: mapreduce_counts and spark_counts contain the same words with same values
    //   Expected: alpha=2, beta=3, gamma=1
    //   (MapReduce returns u32, Spark returns i32 — convert for comparison)
    assert_eq!(
        bench.mapreduce_counts.len(),
        bench.spark_counts.len(),
        "different number of distinct words: mr={:?}, spark={:?}",
        bench.mapreduce_counts,
        bench.spark_counts
    );
    for (word, mr_count) in &bench.mapreduce_counts {
        let spark_count = bench
            .spark_counts
            .get(word)
            .unwrap_or_else(|| panic!("word '{word}' missing from benchmark spark_counts"));
        assert_eq!(
            *mr_count as i32, *spark_count,
            "benchmark count mismatch for word '{word}': mr={mr_count}, spark={spark_count}"
        );
    }

    // Also verify the actual expected values
    assert_eq!(bench.mapreduce_counts.get("alpha"), Some(&2u32), "expected alpha=2");
    assert_eq!(bench.mapreduce_counts.get("beta"), Some(&3u32), "expected beta=3");
    assert_eq!(bench.mapreduce_counts.get("gamma"), Some(&1u32), "expected gamma=1");
}
