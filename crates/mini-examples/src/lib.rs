use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use mini_mapreduce::coordinator::scheduler::{Scheduler, TaskAssignment};
use mini_mapreduce::coordinator::state::CoordinatorState;
use mini_mapreduce::word_count::{WordCountMapper, WordCountReducer};
use mini_mapreduce::worker::{executor, io};
use mini_spark::context::SparkContext;
use mini_spark::rdd::DynData;

/// Run a single-process MapReduce word count over the given input files.
///
/// Returns a `HashMap<String, u32>` mapping each word to its total count
/// across all input files.
pub fn run_mapreduce_wordcount(
    input_paths: Vec<PathBuf>,
    num_reduce: u32,
    output_dir: &Path,
) -> Result<HashMap<String, u32>> {
    anyhow::ensure!(num_reduce > 0, "num_reduce must be greater than 0");

    // 1. Set up coordinator and scheduler
    let state = Arc::new(CoordinatorState::new());
    let scheduler = Arc::new(Scheduler::new(state));

    // 2. Create intermediate directory inside output_dir
    let intermediate_dir = output_dir.join("_intermediate");
    std::fs::create_dir_all(&intermediate_dir)?;

    // 3. Collect input file metadata
    let input_files: Vec<(String, u64)> = input_paths
        .iter()
        .map(|p| {
            let file_len = std::fs::metadata(p)
                .with_context(|| format!("failed to read metadata for {}", p.display()))?
                .len();
            let path_str = p
                .to_str()
                .ok_or_else(|| anyhow::anyhow!("non-UTF8 path: {}", p.display()))?
                .to_string();
            Ok((path_str, file_len))
        })
        .collect::<Result<Vec<_>>>()?;

    // 4. Submit the job
    let output_dir_str = output_dir
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("non-UTF8 output_dir: {}", output_dir.display()))?
        .to_string();
    let _job_id = scheduler.submit_job(
        input_files,
        output_dir_str,
        num_reduce,
        "wc_mapper".to_string(),
        "wc_reducer".to_string(),
    );

    // 5. Create mapper and reducer
    let mapper = WordCountMapper;
    let reducer = WordCountReducer;

    // 6. Run worker loop until no more tasks
    let mut completed = false;
    for _ in 0..1000 {
        match scheduler.assign_task("worker-1") {
            TaskAssignment::Map {
                task_id,
                input_file,
                offset,
                length,
                num_reduce,
                ..
            } => {
                let paths = executor::execute_map(
                    &mapper,
                    &PathBuf::from(&input_file),
                    offset,
                    length,
                    num_reduce,
                    &intermediate_dir,
                    &task_id,
                )?;

                let file_strs: Vec<String> = paths
                    .iter()
                    .map(|p| {
                        p.to_str()
                            .ok_or_else(|| {
                                anyhow::anyhow!(
                                    "non-UTF8 intermediate path: {}",
                                    p.display()
                                )
                            })
                            .map(|s| s.to_string())
                    })
                    .collect::<Result<Vec<_>>>()?;
                scheduler
                    .state
                    .set_task_intermediate_files(&task_id, file_strs.clone());
                scheduler.complete_task(&task_id, file_strs);
            }
            TaskAssignment::Reduce {
                task_id,
                reduce_index,
                intermediate_files,
                output_dir: out_dir,
                ..
            } => {
                let paths: Vec<PathBuf> =
                    intermediate_files.iter().map(PathBuf::from).collect();
                let output_path =
                    PathBuf::from(&out_dir).join(format!("output-{}.txt", reduce_index));
                executor::execute_reduce(&reducer, &paths, &output_path)?;

                let output_path_str = output_path
                    .to_str()
                    .ok_or_else(|| {
                        anyhow::anyhow!("non-UTF8 output path: {}", output_path.display())
                    })?
                    .to_string();
                scheduler.complete_task(&task_id, vec![output_path_str]);
            }
            TaskAssignment::None => {
                completed = true;
                break;
            }
        }
    }
    if !completed {
        anyhow::bail!("worker loop exhausted: exceeded 1000 iterations without completing");
    }

    // 7. Read output files and collect results
    let mut counts: HashMap<String, u32> = HashMap::new();
    for i in 0..num_reduce {
        let output_path = output_dir.join(format!("output-{}.txt", i));
        if output_path.exists() {
            let output = io::read_output(&output_path)?;
            for (k, v) in &output {
                let key = String::from_utf8_lossy(k).to_string();
                let count: u32 = String::from_utf8_lossy(v).parse()?;
                *counts.entry(key).or_insert(0) += count;
            }
        }
    }

    Ok(counts)
}

/// Result of a benchmark comparing MapReduce and Spark word count.
pub struct BenchmarkResult {
    pub mapreduce_duration: Duration,
    pub spark_duration: Duration,
    pub mapreduce_counts: HashMap<String, u32>,
    pub spark_counts: HashMap<String, i32>,
}

/// Run a Spark-based word count over the given input file.
///
/// Returns a `HashMap<String, i32>` mapping each word to its total count.
///
/// # Panics
///
/// Panics if any RDD element is not the expected type. This is a design constraint
/// of the Spark RDD API, where closures do not support `Result` propagation.
pub fn run_spark_wordcount(
    input_path: &Path,
    num_partitions: usize,
) -> Result<HashMap<String, i32>> {
    anyhow::ensure!(num_partitions > 0, "num_partitions must be greater than 0");

    let path_str = input_path
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("non-UTF8 path: {}", input_path.display()))?;

    let sc = SparkContext::new();

    let result = sc
        .text_file(path_str, num_partitions)
        .context("failed to create text_file RDD")?
        .flat_map(|line| {
            let s = line.downcast_ref::<String>().expect("expected String line");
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
                let va = *a.downcast_ref::<i32>().expect("expected i32 value");
                let vb = *b.downcast_ref::<i32>().expect("expected i32 value");
                Arc::new(va + vb) as DynData
            },
            num_partitions,
        )
        .collect()
        .context("failed to collect Spark word count results")?;

    let mut counts: HashMap<String, i32> = HashMap::new();
    for item in &result {
        let pair = item
            .downcast_ref::<(DynData, DynData)>()
            .context("expected (DynData, DynData) pair in Spark result")?;
        let word = pair
            .0
            .downcast_ref::<String>()
            .context("expected String key in Spark result")?
            .clone();
        let count = *pair
            .1
            .downcast_ref::<i32>()
            .context("expected i32 value in Spark result")?;
        counts.insert(word, count);
    }

    Ok(counts)
}

/// Run both MapReduce and Spark word count on the same input and return
/// timing and result information.
pub fn run_benchmark(
    input_path: &Path,
    num_partitions: usize,
) -> Result<BenchmarkResult> {
    // Create a temp dir for MapReduce output
    let tmp_dir = tempfile::tempdir().context("failed to create temp dir for benchmark")?;
    let output_dir = tmp_dir.path().join("mr_output");
    std::fs::create_dir_all(&output_dir)
        .context("failed to create MapReduce output directory")?;

    // Time MapReduce
    let mr_start = Instant::now();
    let num_reduce =
        u32::try_from(num_partitions).context("num_partitions too large for u32")?;
    let mapreduce_counts = run_mapreduce_wordcount(
        vec![input_path.to_path_buf()],
        num_reduce,
        &output_dir,
    )?;
    let mapreduce_duration = mr_start.elapsed();

    // Time Spark
    let spark_start = Instant::now();
    let spark_counts = run_spark_wordcount(input_path, num_partitions)?;
    let spark_duration = spark_start.elapsed();

    Ok(BenchmarkResult {
        mapreduce_duration,
        spark_duration,
        mapreduce_counts,
        spark_counts,
    })
}
