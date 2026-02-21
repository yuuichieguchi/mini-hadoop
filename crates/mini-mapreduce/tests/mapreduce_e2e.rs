use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use mini_common::types::JobStatus;
use mini_mapreduce::coordinator::scheduler::{Scheduler, TaskAssignment};
use mini_mapreduce::coordinator::state::CoordinatorState;
use mini_mapreduce::word_count::{WordCountMapper, WordCountReducer};
use mini_mapreduce::worker::{executor, io};
use tempfile::TempDir;

fn setup() -> (Arc<Scheduler>, TempDir) {
    let state = Arc::new(CoordinatorState::new());
    let scheduler = Arc::new(Scheduler::new(state));
    let dir = TempDir::new().unwrap();
    (scheduler, dir)
}

fn run_worker(
    scheduler: &Scheduler,
    worker_id: &str,
    intermediate_dir: &std::path::Path,
    mapper: &WordCountMapper,
    reducer: &WordCountReducer,
) -> bool {
    match scheduler.assign_task(worker_id) {
        TaskAssignment::Map {
            task_id,
            input_file,
            offset,
            length,
            num_reduce,
            ..
        } => {
            let paths = executor::execute_map(
                mapper,
                &PathBuf::from(&input_file),
                offset,
                length,
                num_reduce,
                intermediate_dir,
                &task_id,
            )
            .unwrap();

            let file_strs: Vec<String> = paths
                .iter()
                .map(|p| p.to_str().unwrap().to_string())
                .collect();
            scheduler
                .state
                .set_task_intermediate_files(&task_id, file_strs.clone());
            scheduler.complete_task(&task_id, file_strs);
            true
        }
        TaskAssignment::Reduce {
            task_id,
            reduce_index,
            intermediate_files,
            output_dir,
            ..
        } => {
            let paths: Vec<PathBuf> = intermediate_files.iter().map(PathBuf::from).collect();
            let output_path =
                PathBuf::from(&output_dir).join(format!("output-{}.txt", reduce_index));
            executor::execute_reduce(reducer, &paths, &output_path).unwrap();

            scheduler.complete_task(&task_id, vec![output_path.to_str().unwrap().to_string()]);
            true
        }
        TaskAssignment::None => false,
    }
}

#[test]
fn test_e2e_word_count_single_file() {
    let (scheduler, dir) = setup();
    let input = dir.path().join("input.txt");
    std::fs::write(&input, "hello world\nhello rust\n").unwrap();

    let intermediate_dir = dir.path().join("intermediate");
    std::fs::create_dir(&intermediate_dir).unwrap();
    let output_dir = dir.path().join("output");
    std::fs::create_dir(&output_dir).unwrap();

    let file_len = std::fs::metadata(&input).unwrap().len();
    let job_id = scheduler.submit_job(
        vec![(input.to_str().unwrap().to_string(), file_len)],
        output_dir.to_str().unwrap().to_string(),
        1,
        "wc_mapper".to_string(),
        "wc_reducer".to_string(),
    );

    let mapper = WordCountMapper;
    let reducer = WordCountReducer;

    // Run workers until no more tasks
    for _ in 0..10 {
        if !run_worker(&scheduler, "w1", &intermediate_dir, &mapper, &reducer) {
            break;
        }
    }

    assert_eq!(
        scheduler.state.get_job_status(&job_id),
        Some(JobStatus::Completed)
    );

    // Read output
    let output = io::read_output(&output_dir.join("output-0.txt")).unwrap();
    let counts: HashMap<String, String> = output
        .iter()
        .map(|(k, v)| {
            (
                String::from_utf8_lossy(k).to_string(),
                String::from_utf8_lossy(v).to_string(),
            )
        })
        .collect();

    assert_eq!(counts.get("hello"), Some(&"2".to_string()));
    assert_eq!(counts.get("world"), Some(&"1".to_string()));
    assert_eq!(counts.get("rust"), Some(&"1".to_string()));
}

#[test]
fn test_e2e_word_count_multiple_files_multiple_workers() {
    let (scheduler, dir) = setup();

    let input1 = dir.path().join("input1.txt");
    let input2 = dir.path().join("input2.txt");
    std::fs::write(&input1, "hello world\nhello rust\n").unwrap();
    std::fs::write(&input2, "world rust rust\nhello world\n").unwrap();

    let intermediate_dir = dir.path().join("intermediate");
    std::fs::create_dir(&intermediate_dir).unwrap();
    let output_dir = dir.path().join("output");
    std::fs::create_dir(&output_dir).unwrap();

    let len1 = std::fs::metadata(&input1).unwrap().len();
    let len2 = std::fs::metadata(&input2).unwrap().len();
    let job_id = scheduler.submit_job(
        vec![
            (input1.to_str().unwrap().to_string(), len1),
            (input2.to_str().unwrap().to_string(), len2),
        ],
        output_dir.to_str().unwrap().to_string(),
        2,
        "wc_mapper".to_string(),
        "wc_reducer".to_string(),
    );

    let mapper = WordCountMapper;
    let reducer = WordCountReducer;

    // Simulate 3 workers
    let workers = ["w1", "w2", "w3"];
    for _ in 0..20 {
        let mut any_work = false;
        for worker in &workers {
            if run_worker(&scheduler, worker, &intermediate_dir, &mapper, &reducer) {
                any_work = true;
            }
        }
        if !any_work {
            break;
        }
    }

    assert_eq!(
        scheduler.state.get_job_status(&job_id),
        Some(JobStatus::Completed)
    );

    // Collect results from all output partitions
    let mut all_counts: HashMap<String, u32> = HashMap::new();
    for i in 0..2 {
        let output_path = output_dir.join(format!("output-{}.txt", i));
        if output_path.exists() {
            let output = io::read_output(&output_path).unwrap();
            for (k, v) in &output {
                let key = String::from_utf8_lossy(k).to_string();
                let count: u32 = String::from_utf8_lossy(v).parse().unwrap();
                *all_counts.entry(key).or_insert(0) += count;
            }
        }
    }

    assert_eq!(all_counts.get("hello"), Some(&3));
    assert_eq!(all_counts.get("world"), Some(&3));
    assert_eq!(all_counts.get("rust"), Some(&3));
}

#[test]
fn test_e2e_fault_tolerance() {
    let (scheduler, dir) = setup();

    let input1 = dir.path().join("input1.txt");
    let input2 = dir.path().join("input2.txt");
    std::fs::write(&input1, "hello world\n").unwrap();
    std::fs::write(&input2, "hello rust\n").unwrap();

    let intermediate_dir = dir.path().join("intermediate");
    std::fs::create_dir(&intermediate_dir).unwrap();
    let output_dir = dir.path().join("output");
    std::fs::create_dir(&output_dir).unwrap();

    let len1 = std::fs::metadata(&input1).unwrap().len();
    let len2 = std::fs::metadata(&input2).unwrap().len();
    let job_id = scheduler.submit_job(
        vec![
            (input1.to_str().unwrap().to_string(), len1),
            (input2.to_str().unwrap().to_string(), len2),
        ],
        output_dir.to_str().unwrap().to_string(),
        1,
        "wc_mapper".to_string(),
        "wc_reducer".to_string(),
    );

    let mapper = WordCountMapper;
    let reducer = WordCountReducer;

    // Worker w1 picks up first map task but "fails"
    match scheduler.assign_task("w1") {
        TaskAssignment::Map { task_id, .. } => {
            // Simulate failure - don't complete, just fail the task
            scheduler.fail_task(&task_id);
        }
        _ => panic!("Expected Map assignment"),
    }

    // Now run workers normally - the failed task should be reassigned
    for _ in 0..20 {
        let mut any_work = false;
        for worker in &["w2", "w3"] {
            if run_worker(&scheduler, worker, &intermediate_dir, &mapper, &reducer) {
                any_work = true;
            }
        }
        if !any_work {
            break;
        }
    }

    assert_eq!(
        scheduler.state.get_job_status(&job_id),
        Some(JobStatus::Completed)
    );

    // Verify correctness
    let output = io::read_output(&output_dir.join("output-0.txt")).unwrap();
    let counts: HashMap<String, String> = output
        .iter()
        .map(|(k, v)| {
            (
                String::from_utf8_lossy(k).to_string(),
                String::from_utf8_lossy(v).to_string(),
            )
        })
        .collect();

    assert_eq!(counts.get("hello"), Some(&"2".to_string()));
    assert_eq!(counts.get("world"), Some(&"1".to_string()));
    assert_eq!(counts.get("rust"), Some(&"1".to_string()));
}
