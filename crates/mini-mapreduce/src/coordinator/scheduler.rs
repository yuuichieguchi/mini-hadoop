use std::sync::Arc;
use std::time::Duration;

use mini_common::types::{JobStatus, TaskStatus, TaskType};

use super::state::CoordinatorState;

pub enum TaskAssignment {
    Map {
        task_id: String,
        job_id: String,
        input_file: String,
        offset: u64,
        length: u64,
        num_reduce: u32,
    },
    Reduce {
        task_id: String,
        job_id: String,
        reduce_index: u32,
        intermediate_files: Vec<String>,
        output_dir: String,
    },
    None,
}

pub struct Scheduler {
    pub state: Arc<CoordinatorState>,
}

impl Scheduler {
    pub fn new(state: Arc<CoordinatorState>) -> Self {
        Self { state }
    }

    pub fn submit_job(
        &self,
        input_files: Vec<(String, u64)>,
        output_dir: String,
        num_reduce: u32,
        mapper_id: String,
        reducer_id: String,
    ) -> String {
        let job_id = uuid::Uuid::new_v4().to_string();
        self.state
            .create_job(&job_id, num_reduce, &output_dir, &mapper_id, &reducer_id);
        self.state.update_job_status(&job_id, JobStatus::MapPhase);

        for (file, file_len) in &input_files {
            self.state.create_map_task(&job_id, file, 0, *file_len);
        }

        job_id
    }

    pub fn assign_task(&self, worker_id: &str) -> TaskAssignment {
        // Try to assign a map task first (atomic claim)
        if let Some(task_id) = self.state.claim_idle_task(TaskType::Map, worker_id) {
            let task = match self.state.get_task(&task_id) {
                Some(t) => t,
                None => return TaskAssignment::None,
            };
            let job = match self.state.get_job(&task.job_id) {
                Some(j) => j,
                None => return TaskAssignment::None,
            };
            return TaskAssignment::Map {
                task_id: task.task_id,
                job_id: task.job_id,
                input_file: task.input_file.unwrap_or_default(),
                offset: task.offset,
                length: task.length,
                num_reduce: job.num_reduce,
            };
        }

        // Check if any job has all maps completed but no reduce tasks created yet
        let job_ids: Vec<String> = self
            .state
            .jobs
            .iter()
            .filter(|e| e.value().status == JobStatus::MapPhase)
            .map(|e| e.key().clone())
            .collect();

        for job_id in job_ids {
            if self.state.all_maps_completed(&job_id) {
                if !self.state.transition_job_status(
                    &job_id,
                    JobStatus::MapPhase,
                    JobStatus::ReducePhase,
                ) {
                    continue;
                }
                self.state.create_reduce_tasks(&job_id);

                // Set intermediate files on reduce tasks
                let map_outputs = self.state.get_map_output_files(&job_id);
                if let Some(job_refreshed) = self.state.get_job(&job_id) {
                    for (i, reduce_tid) in job_refreshed.reduce_tasks.iter().enumerate() {
                        let reduce_inputs: Vec<String> = map_outputs
                            .iter()
                            .filter_map(|files| files.get(i).cloned())
                            .collect();
                        self.state
                            .set_task_intermediate_files(reduce_tid, reduce_inputs);
                    }
                }
            }
        }

        // Try to assign a reduce task (atomic claim)
        if let Some(task_id) = self.state.claim_idle_task(TaskType::Reduce, worker_id) {
            let task = match self.state.get_task(&task_id) {
                Some(t) => t,
                None => return TaskAssignment::None,
            };
            let job = match self.state.get_job(&task.job_id) {
                Some(j) => j,
                None => return TaskAssignment::None,
            };
            return TaskAssignment::Reduce {
                task_id: task.task_id,
                job_id: task.job_id,
                reduce_index: task.reduce_index.unwrap_or(0),
                intermediate_files: task.intermediate_files,
                output_dir: job.output_dir,
            };
        }

        TaskAssignment::None
    }

    pub fn complete_task(&self, task_id: &str, output_files: Vec<String>) {
        self.state.complete_task(task_id, output_files);

        if let Some(task) = self.state.get_task(task_id) {
            if task.task_type == TaskType::Reduce && self.state.all_reduces_completed(&task.job_id)
            {
                self.state
                    .update_job_status(&task.job_id, JobStatus::Completed);
            }
        }
    }

    pub fn fail_task(&self, task_id: &str) {
        self.state.fail_task(task_id);
    }

    pub fn check_stale_workers(&self, timeout: Duration) -> Vec<String> {
        let stale = self.state.get_stale_workers(timeout);
        for worker_id in &stale {
            let task_ids: Vec<String> = self
                .state
                .tasks
                .iter()
                .filter(|e| {
                    e.value().assigned_worker.as_deref() == Some(worker_id)
                        && e.value().status == TaskStatus::InProgress
                })
                .map(|e| e.key().clone())
                .collect();

            for task_id in task_ids {
                self.state.fail_task(&task_id);
            }
            self.state.remove_worker(worker_id);
        }
        stale
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::TempDir;

    fn setup_scheduler() -> (Scheduler, TempDir) {
        let state = Arc::new(CoordinatorState::new());
        let scheduler = Scheduler::new(state);
        let dir = TempDir::new().unwrap();
        (scheduler, dir)
    }

    #[test]
    fn test_submit_job_creates_map_tasks() {
        let (scheduler, dir) = setup_scheduler();
        let input = dir.path().join("input.txt");
        fs::write(&input, "hello world\n").unwrap();

        let file_len = fs::metadata(&input).unwrap().len();
        let job_id = scheduler.submit_job(
            vec![(input.to_str().unwrap().to_string(), file_len)],
            "/output".to_string(),
            2,
            "mapper".to_string(),
            "reducer".to_string(),
        );

        let job = scheduler.state.get_job(&job_id).unwrap();
        assert_eq!(job.status, JobStatus::MapPhase);
        assert_eq!(job.map_tasks.len(), 1);
        assert_eq!(job.num_reduce, 2);
    }

    #[test]
    fn test_assign_map_task() {
        let (scheduler, dir) = setup_scheduler();
        let input = dir.path().join("input.txt");
        fs::write(&input, "hello\n").unwrap();

        let file_len = fs::metadata(&input).unwrap().len();
        scheduler.submit_job(
            vec![(input.to_str().unwrap().to_string(), file_len)],
            "/output".to_string(),
            1,
            "mapper".to_string(),
            "reducer".to_string(),
        );

        scheduler.state.register_worker("w1", "127.0.0.1:8001");

        match scheduler.assign_task("w1") {
            TaskAssignment::Map { input_file, .. } => {
                assert_eq!(input_file, input.to_str().unwrap());
            }
            _ => panic!("Expected Map assignment"),
        }
    }

    #[test]
    fn test_no_task_available() {
        let (scheduler, _dir) = setup_scheduler();
        scheduler.state.register_worker("w1", "127.0.0.1:8001");

        match scheduler.assign_task("w1") {
            TaskAssignment::None => {}
            _ => panic!("Expected None"),
        }
    }

    #[test]
    fn test_complete_all_maps_transitions_to_reduce() {
        let (scheduler, dir) = setup_scheduler();
        let input = dir.path().join("input.txt");
        fs::write(&input, "hello\n").unwrap();

        let file_len = fs::metadata(&input).unwrap().len();
        let job_id = scheduler.submit_job(
            vec![(input.to_str().unwrap().to_string(), file_len)],
            "/output".to_string(),
            2,
            "mapper".to_string(),
            "reducer".to_string(),
        );

        let job = scheduler.state.get_job(&job_id).unwrap();
        let map_tid = &job.map_tasks[0];
        scheduler.state.assign_task(map_tid, "w1");
        scheduler
            .state
            .set_task_intermediate_files(map_tid, vec!["f0".to_string(), "f1".to_string()]);
        scheduler.complete_task(map_tid, vec![]);

        match scheduler.assign_task("w1") {
            TaskAssignment::Reduce {
                reduce_index,
                intermediate_files,
                ..
            } => {
                assert!(reduce_index < 2);
                assert!(!intermediate_files.is_empty());
            }
            _ => panic!("Expected Reduce assignment"),
        }

        let job = scheduler.state.get_job(&job_id).unwrap();
        assert_eq!(job.status, JobStatus::ReducePhase);
    }

    #[test]
    fn test_complete_all_reduces_marks_job_completed() {
        let (scheduler, dir) = setup_scheduler();
        let input = dir.path().join("input.txt");
        fs::write(&input, "hello\n").unwrap();

        let file_len = fs::metadata(&input).unwrap().len();
        let job_id = scheduler.submit_job(
            vec![(input.to_str().unwrap().to_string(), file_len)],
            "/output".to_string(),
            1,
            "mapper".to_string(),
            "reducer".to_string(),
        );

        // Complete map phase
        let job = scheduler.state.get_job(&job_id).unwrap();
        let map_tid = job.map_tasks[0].clone();
        scheduler.state.assign_task(&map_tid, "w1");
        scheduler
            .state
            .set_task_intermediate_files(&map_tid, vec!["f0".to_string()]);
        scheduler.complete_task(&map_tid, vec![]);

        // Trigger reduce creation
        scheduler.assign_task("w1");

        // Complete reduce task
        let job = scheduler.state.get_job(&job_id).unwrap();
        let reduce_tid = job.reduce_tasks[0].clone();
        scheduler.complete_task(&reduce_tid, vec!["output.txt".to_string()]);

        assert_eq!(
            scheduler.state.get_job_status(&job_id),
            Some(JobStatus::Completed)
        );
    }

    #[test]
    fn test_fail_task_allows_reassignment() {
        let (scheduler, dir) = setup_scheduler();
        let input = dir.path().join("input.txt");
        fs::write(&input, "hello\n").unwrap();

        let file_len = fs::metadata(&input).unwrap().len();
        scheduler.submit_job(
            vec![(input.to_str().unwrap().to_string(), file_len)],
            "/output".to_string(),
            1,
            "mapper".to_string(),
            "reducer".to_string(),
        );

        if let TaskAssignment::Map { task_id, .. } = scheduler.assign_task("w1") {
            scheduler.fail_task(&task_id);

            match scheduler.assign_task("w2") {
                TaskAssignment::Map {
                    task_id: new_tid, ..
                } => {
                    assert_eq!(new_tid, task_id);
                }
                _ => panic!("Expected Map reassignment"),
            }
        } else {
            panic!("Expected Map assignment");
        }
    }

    #[test]
    fn test_check_stale_workers() {
        let (scheduler, dir) = setup_scheduler();
        let input = dir.path().join("input.txt");
        fs::write(&input, "hello\n").unwrap();

        let file_len = fs::metadata(&input).unwrap().len();
        scheduler.submit_job(
            vec![(input.to_str().unwrap().to_string(), file_len)],
            "/output".to_string(),
            1,
            "mapper".to_string(),
            "reducer".to_string(),
        );

        scheduler.state.register_worker("w1", "127.0.0.1:8001");

        let task_id = match scheduler.assign_task("w1") {
            TaskAssignment::Map { task_id, .. } => task_id,
            _ => panic!("Expected Map"),
        };

        // Make w1 stale
        scheduler.state.workers.alter("w1", |_, mut info| {
            info.last_heartbeat = std::time::Instant::now() - std::time::Duration::from_secs(20);
            info
        });

        let stale = scheduler.check_stale_workers(Duration::from_secs(10));
        assert_eq!(stale, vec!["w1".to_string()]);

        let task = scheduler.state.get_task(&task_id).unwrap();
        assert_eq!(task.status, TaskStatus::Idle);
        assert!(task.assigned_worker.is_none());
    }

    // ==================== C-2 Regression Test ====================
    // Verify assign_task does not panic when no tasks exist (empty state).
    // The current code has .unwrap() calls on get_task/get_job that could
    // panic if ever reached with invalid state. This test guards against
    // regressions where assign_task might panic instead of returning None.

    #[test]
    fn test_assign_task_does_not_panic_on_missing_task() {
        // Given: A scheduler with completely empty state (no jobs, no tasks)
        let state = Arc::new(CoordinatorState::new());
        let scheduler = Scheduler::new(state);

        // When: assign_task is called with a worker id
        // Then: It should return TaskAssignment::None without panicking
        match scheduler.assign_task("w1") {
            TaskAssignment::None => {} // expected
            TaskAssignment::Map { .. } => {
                panic!("Expected TaskAssignment::None, got Map")
            }
            TaskAssignment::Reduce { .. } => {
                panic!("Expected TaskAssignment::None, got Reduce")
            }
        }
    }
}
