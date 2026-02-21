use mini_spark::context::SparkContext;
use mini_spark::rdd::DynData;
use std::io::Write;
use std::sync::Arc;
use tempfile::NamedTempFile;

#[test]
fn test_e2e_simple_collect() {
    // Given: a SparkContext with parallelized data [10, 20, 30]
    let sc = SparkContext::new();

    // When: collecting immediately
    let result = sc
        .parallelize(vec![10, 20, 30], 1)
        .unwrap()
        .collect()
        .unwrap();

    // Then: should return [10, 20, 30]
    let values: Vec<i32> = result
        .iter()
        .map(|d| *d.downcast_ref::<i32>().unwrap())
        .collect();
    assert_eq!(values, vec![10, 20, 30]);
}

#[test]
fn test_e2e_map() {
    // Given: parallelized data [1, 2, 3]
    let sc = SparkContext::new();

    // When: mapping each element to x * 10 and collecting
    let result = sc
        .parallelize(vec![1, 2, 3], 1)
        .unwrap()
        .map(|d| {
            let v = *d.downcast_ref::<i32>().unwrap();
            Arc::new(v * 10) as DynData
        })
        .collect()
        .unwrap();

    // Then: should return [10, 20, 30]
    let values: Vec<i32> = result
        .iter()
        .map(|d| *d.downcast_ref::<i32>().unwrap())
        .collect();
    assert_eq!(values, vec![10, 20, 30]);
}

#[test]
fn test_e2e_filter() {
    // Given: parallelized data [1, 2, 3, 4, 5, 6]
    let sc = SparkContext::new();

    // When: filtering for even numbers and collecting
    let result = sc
        .parallelize(vec![1, 2, 3, 4, 5, 6], 1)
        .unwrap()
        .filter(|d| {
            let v = *d.downcast_ref::<i32>().unwrap();
            v % 2 == 0
        })
        .collect()
        .unwrap();

    // Then: should return [2, 4, 6]
    let values: Vec<i32> = result
        .iter()
        .map(|d| *d.downcast_ref::<i32>().unwrap())
        .collect();
    assert_eq!(values, vec![2, 4, 6]);
}

#[test]
fn test_e2e_flat_map() {
    // Given: parallelized data ["hello world", "foo"]
    let sc = SparkContext::new();

    // When: flat_mapping each string into words and collecting
    let result = sc
        .parallelize(
            vec!["hello world".to_string(), "foo".to_string()],
            1,
        )
        .unwrap()
        .flat_map(|d| {
            let s = d.downcast_ref::<String>().unwrap();
            s.split_whitespace()
                .map(|w| Arc::new(w.to_string()) as DynData)
                .collect()
        })
        .collect()
        .unwrap();

    // Then: should return ["hello", "world", "foo"]
    let words: Vec<String> = result
        .iter()
        .map(|d| d.downcast_ref::<String>().unwrap().clone())
        .collect();
    assert_eq!(words, vec!["hello", "world", "foo"]);
}

#[test]
fn test_e2e_word_count() {
    // Given: a temp file with "hello world hello\nspark hello world"
    let mut tmp = NamedTempFile::new().unwrap();
    writeln!(tmp, "hello world hello").unwrap();
    writeln!(tmp, "spark hello world").unwrap();

    let sc = SparkContext::new();

    // When: running a word count pipeline (text_file -> flat_map -> reduce_by_key -> collect)
    let result = sc
        .text_file(tmp.path().to_str().unwrap(), 2)
        .unwrap()
        .flat_map(|line| {
            let s = line.downcast_ref::<String>().unwrap();
            s.split_whitespace()
                .map(|w| {
                    Arc::new((
                        Arc::new(w.to_string()) as DynData,
                        Arc::new(1i32) as DynData,
                    )) as DynData
                })
                .collect()
        })
        .reduce_by_key(
            |a, b| {
                let va = *a.downcast_ref::<i32>().unwrap();
                let vb = *b.downcast_ref::<i32>().unwrap();
                Arc::new(va + vb) as DynData
            },
            2,
        )
        .collect()
        .unwrap();

    // Then: should produce word counts: hello=3, world=2, spark=1
    let mut counts: std::collections::HashMap<String, i32> =
        std::collections::HashMap::new();
    for item in &result {
        let pair = item
            .downcast_ref::<(DynData, DynData)>()
            .unwrap();
        let word = pair.0.downcast_ref::<String>().unwrap().clone();
        let count = *pair.1.downcast_ref::<i32>().unwrap();
        counts.insert(word, count);
    }

    assert_eq!(counts.get("hello"), Some(&3));
    assert_eq!(counts.get("world"), Some(&2));
    assert_eq!(counts.get("spark"), Some(&1));
    assert_eq!(counts.len(), 3);
}

#[test]
fn test_e2e_chain_transforms() {
    // Given: parallelized data [1, 2, 3, 4, 5]
    let sc = SparkContext::new();

    // When: chaining map(x * 2) -> filter(> 5) and collecting
    let result = sc
        .parallelize(vec![1, 2, 3, 4, 5], 1)
        .unwrap()
        .map(|d| {
            let v = *d.downcast_ref::<i32>().unwrap();
            Arc::new(v * 2) as DynData
        })
        .filter(|d| {
            let v = *d.downcast_ref::<i32>().unwrap();
            v > 5
        })
        .collect()
        .unwrap();

    // Then: [2, 4, 6, 8, 10] filtered to [6, 8, 10]
    let values: Vec<i32> = result
        .iter()
        .map(|d| *d.downcast_ref::<i32>().unwrap())
        .collect();
    assert_eq!(values, vec![6, 8, 10]);
}

#[test]
fn test_e2e_empty_input() {
    // Given: an empty Vec parallelized
    let sc = SparkContext::new();

    // When: collecting the empty RDD
    let result = sc
        .parallelize::<i32>(vec![], 1)
        .unwrap()
        .collect()
        .unwrap();

    // Then: should return empty result
    assert!(result.is_empty());
}

#[test]
fn test_e2e_count() {
    // Given: parallelized data [1, 2, 3, 4, 5] in 2 partitions
    let sc = SparkContext::new();

    // When: calling count
    let count = sc
        .parallelize(vec![1, 2, 3, 4, 5], 2)
        .unwrap()
        .count()
        .unwrap();

    // Then: should return 5
    assert_eq!(count, 5);
}
