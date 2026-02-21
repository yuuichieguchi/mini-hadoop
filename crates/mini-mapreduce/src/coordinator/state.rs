use std::time::{Duration, Instant};

use dashmap::DashMap;
use mini_common::types::{JobStatus, TaskStatus, TaskType};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq)]
pub enum WorkerStatus {
    Idle,
    Busy,
}

#[derive(Debug, Clone)]
pub struct WorkerInfo {
    pub worker_id: String,
    pub address: String,
    pub last_heartbeat: Instant,
    pub status: WorkerStatus,
}

#[derive(Debug, Clone)]
pub struct JobInfo {
    pub job_id: String,
    pub status: JobStatus,
    pub map_tasks: Vec<String>,
    pub reduce_tasks: Vec<String>,
    pub num_reduce: u32,
    pub output_dir: String,
    pub mapper_id: String,
    pub reducer_id: String,
}

#[derive(Debug, Clone)]
pub struct TaskInfo {
    pub task_id: String,
    pub job_id: String,
    pub task_type: TaskType,
    pub status: TaskStatus,
    pub assigned_worker: Option<String>,
    pub input_file: Option<String>,
    pub offset: u64,
    pub length: u64,
    pub reduce_index: Option<u32>,
    pub intermediate_files: Vec<String>,
    pub output_files: Vec<String>,
}

pub struct CoordinatorState {
    pub workers: DashMap<String, WorkerInfo>,
    pub jobs: DashMap<String, JobInfo>,
    pub tasks: DashMap<String, TaskInfo>,
}

impl Default for CoordinatorState {
    fn default() -> Self {
        Self::new()
    }
}

impl CoordinatorState {
    pub fn new() -> Self {
        Self {
            workers: DashMap::new(),
            jobs: DashMap::new(),
            tasks: DashMap::new(),
        }
    }

    pub fn register_worker(&self, worker_id: &str, address: &str) {
        self.workers.insert(
            worker_id.to_string(),
            WorkerInfo {
                worker_id: worker_id.to_string(),
                address: address.to_string(),
                last_heartbeat: Instant::now(),
                status: WorkerStatus::Idle,
            },
        );
    }

    pub fn remove_worker(&self, worker_id: &str) {
        self.workers.remove(worker_id);
    }

    pub fn update_heartbeat(&self, worker_id: &str) -> bool {
        if let Some(mut worker) = self.workers.get_mut(worker_id) {
            worker.last_heartbeat = Instant::now();
            true
        } else {
            false
        }
    }

    pub fn get_stale_workers(&self, timeout: Duration) -> Vec<String> {
        let now = Instant::now();
        self.workers
            .iter()
            .filter(|entry| now.duration_since(entry.value().last_heartbeat) > timeout)
            .map(|entry| entry.key().clone())
            .collect()
    }

    pub fn create_job(
        &self,
        job_id: &str,
        num_reduce: u32,
        output_dir: &str,
        mapper_id: &str,
        reducer_id: &str,
    ) {
        self.jobs.insert(
            job_id.to_string(),
            JobInfo {
                job_id: job_id.to_string(),
                status: JobStatus::Pending,
                map_tasks: Vec::new(),
                reduce_tasks: Vec::new(),
                num_reduce,
                output_dir: output_dir.to_string(),
                mapper_id: mapper_id.to_string(),
                reducer_id: reducer_id.to_string(),
            },
        );
    }

    pub fn get_job_status(&self, job_id: &str) -> Option<JobStatus> {
        self.jobs.get(job_id).map(|j| j.status)
    }

    pub fn update_job_status(&self, job_id: &str, status: JobStatus) -> bool {
        if let Some(mut job) = self.jobs.get_mut(job_id) {
            job.status = status;
            true
        } else {
            false
        }
    }

    /// Compare-and-swap job status transition. Returns true only if current status matches `expected`.
    /// This prevents duplicate transitions when multiple threads race to transition the same job.
    pub fn transition_job_status(&self, job_id: &str, expected: JobStatus, new: JobStatus) -> bool {
        if let Some(mut job) = self.jobs.get_mut(job_id) {
            if job.status == expected {
                job.status = new;
                return true;
            }
        }
        false
    }

    pub fn create_map_task(
        &self,
        job_id: &str,
        input_file: &str,
        offset: u64,
        length: u64,
    ) -> String {
        let task_id = Uuid::new_v4().to_string();
        self.tasks.insert(
            task_id.clone(),
            TaskInfo {
                task_id: task_id.clone(),
                job_id: job_id.to_string(),
                task_type: TaskType::Map,
                status: TaskStatus::Idle,
                assigned_worker: None,
                input_file: Some(input_file.to_string()),
                offset,
                length,
                reduce_index: None,
                intermediate_files: Vec::new(),
                output_files: Vec::new(),
            },
        );
        if let Some(mut job) = self.jobs.get_mut(job_id) {
            job.map_tasks.push(task_id.clone());
        }
        task_id
    }

    pub fn create_reduce_tasks(&self, job_id: &str) -> Vec<String> {
        let num_reduce = match self.jobs.get(job_id) {
            Some(job) => job.num_reduce,
            None => return Vec::new(),
        };

        let mut task_ids = Vec::new();
        for i in 0..num_reduce {
            let task_id = Uuid::new_v4().to_string();
            self.tasks.insert(
                task_id.clone(),
                TaskInfo {
                    task_id: task_id.clone(),
                    job_id: job_id.to_string(),
                    task_type: TaskType::Reduce,
                    status: TaskStatus::Idle,
                    assigned_worker: None,
                    input_file: None,
                    offset: 0,
                    length: 0,
                    reduce_index: Some(i),
                    intermediate_files: Vec::new(),
                    output_files: Vec::new(),
                },
            );
            task_ids.push(task_id);
        }

        if let Some(mut job) = self.jobs.get_mut(job_id) {
            job.reduce_tasks = task_ids.clone();
        }

        task_ids
    }

    /// Atomically find an idle task of the given type and assign it to the worker.
    /// Uses DashMap::iter_mut() to hold the entry lock during the find+assign operation,
    /// eliminating the TOCTOU race between get_idle_task() and assign_task().
    pub fn claim_idle_task(&self, task_type: TaskType, worker_id: &str) -> Option<String> {
        for mut entry in self.tasks.iter_mut() {
            let task = entry.value_mut();
            if task.task_type == task_type && task.status == TaskStatus::Idle {
                task.status = TaskStatus::InProgress;
                task.assigned_worker = Some(worker_id.to_string());
                return Some(task.task_id.clone());
            }
        }
        None
    }

    pub fn get_idle_task(&self, task_type: TaskType) -> Option<String> {
        self.tasks
            .iter()
            .find(|entry| {
                entry.value().task_type == task_type && entry.value().status == TaskStatus::Idle
            })
            .map(|entry| entry.key().clone())
    }

    pub fn assign_task(&self, task_id: &str, worker_id: &str) -> bool {
        if let Some(mut task) = self.tasks.get_mut(task_id) {
            task.status = TaskStatus::InProgress;
            task.assigned_worker = Some(worker_id.to_string());
            true
        } else {
            false
        }
    }

    pub fn complete_task(&self, task_id: &str, output_files: Vec<String>) -> bool {
        if let Some(mut task) = self.tasks.get_mut(task_id) {
            task.status = TaskStatus::Completed;
            task.output_files = output_files;
            true
        } else {
            false
        }
    }

    pub fn fail_task(&self, task_id: &str) -> bool {
        if let Some(mut task) = self.tasks.get_mut(task_id) {
            task.status = TaskStatus::Idle;
            task.assigned_worker = None;
            true
        } else {
            false
        }
    }

    pub fn all_maps_completed(&self, job_id: &str) -> bool {
        let job = match self.jobs.get(job_id) {
            Some(j) => j,
            None => return false,
        };
        if job.map_tasks.is_empty() {
            return false;
        }
        job.map_tasks.iter().all(|tid| {
            self.tasks
                .get(tid)
                .map(|t| t.status == TaskStatus::Completed)
                .unwrap_or(false)
        })
    }

    pub fn all_reduces_completed(&self, job_id: &str) -> bool {
        let job = match self.jobs.get(job_id) {
            Some(j) => j,
            None => return false,
        };
        if job.reduce_tasks.is_empty() {
            return false;
        }
        job.reduce_tasks.iter().all(|tid| {
            self.tasks
                .get(tid)
                .map(|t| t.status == TaskStatus::Completed)
                .unwrap_or(false)
        })
    }

    pub fn get_task(&self, task_id: &str) -> Option<TaskInfo> {
        self.tasks.get(task_id).map(|t| t.value().clone())
    }

    pub fn get_job(&self, job_id: &str) -> Option<JobInfo> {
        self.jobs.get(job_id).map(|j| j.value().clone())
    }

    pub fn get_map_output_files(&self, job_id: &str) -> Vec<Vec<String>> {
        let job = match self.jobs.get(job_id) {
            Some(j) => j,
            None => return Vec::new(),
        };
        job.map_tasks
            .iter()
            .filter_map(|tid| self.tasks.get(tid).map(|t| t.intermediate_files.clone()))
            .collect()
    }

    pub fn set_task_intermediate_files(&self, task_id: &str, files: Vec<String>) {
        if let Some(mut task) = self.tasks.get_mut(task_id) {
            task.intermediate_files = files;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn test_register_and_remove_worker() {
        let state = CoordinatorState::new();
        state.register_worker("w1", "127.0.0.1:8001");
        assert!(state.workers.contains_key("w1"));

        state.remove_worker("w1");
        assert!(!state.workers.contains_key("w1"));
    }

    #[test]
    fn test_update_heartbeat() {
        let state = CoordinatorState::new();
        assert!(!state.update_heartbeat("nonexistent"));

        state.register_worker("w1", "127.0.0.1:8001");
        assert!(state.update_heartbeat("w1"));
    }

    #[test]
    fn test_get_stale_workers() {
        let state = CoordinatorState::new();
        state.register_worker("w1", "127.0.0.1:8001");

        // Manually set heartbeat to the past
        state.workers.alter("w1", |_, mut info| {
            info.last_heartbeat = Instant::now() - Duration::from_secs(20);
            info
        });

        let stale = state.get_stale_workers(Duration::from_secs(10));
        assert_eq!(stale.len(), 1);
        assert_eq!(stale[0], "w1");

        // Fresh worker should not be stale
        state.register_worker("w2", "127.0.0.1:8002");
        let stale = state.get_stale_workers(Duration::from_secs(10));
        assert_eq!(stale.len(), 1);
    }

    #[test]
    fn test_create_job_and_status() {
        let state = CoordinatorState::new();
        state.create_job("job1", 3, "/output", "wc_mapper", "wc_reducer");

        let status = state.get_job_status("job1");
        assert_eq!(status, Some(JobStatus::Pending));

        assert!(state.update_job_status("job1", JobStatus::MapPhase));
        assert_eq!(state.get_job_status("job1"), Some(JobStatus::MapPhase));

        assert!(!state.update_job_status("nonexistent", JobStatus::Failed));
    }

    #[test]
    fn test_create_map_tasks() {
        let state = CoordinatorState::new();
        state.create_job("job1", 3, "/output", "mapper", "reducer");

        let t1 = state.create_map_task("job1", "input1.txt", 0, 1000);
        let t2 = state.create_map_task("job1", "input2.txt", 0, 2000);

        let job = state.get_job("job1").unwrap();
        assert_eq!(job.map_tasks.len(), 2);
        assert!(job.map_tasks.contains(&t1));
        assert!(job.map_tasks.contains(&t2));

        let task = state.get_task(&t1).unwrap();
        assert_eq!(task.task_type, TaskType::Map);
        assert_eq!(task.status, TaskStatus::Idle);
        assert_eq!(task.input_file.as_deref(), Some("input1.txt"));
    }

    #[test]
    fn test_create_reduce_tasks() {
        let state = CoordinatorState::new();
        state.create_job("job1", 3, "/output", "mapper", "reducer");

        let reduce_ids = state.create_reduce_tasks("job1");
        assert_eq!(reduce_ids.len(), 3);

        let job = state.get_job("job1").unwrap();
        assert_eq!(job.reduce_tasks.len(), 3);

        for (i, tid) in reduce_ids.iter().enumerate() {
            let task = state.get_task(tid).unwrap();
            assert_eq!(task.task_type, TaskType::Reduce);
            assert_eq!(task.status, TaskStatus::Idle);
            assert_eq!(task.reduce_index, Some(i as u32));
        }
    }

    #[test]
    fn test_assign_and_complete_task() {
        let state = CoordinatorState::new();
        state.create_job("job1", 1, "/output", "mapper", "reducer");
        let tid = state.create_map_task("job1", "input.txt", 0, 100);

        assert!(state.assign_task(&tid, "w1"));
        let task = state.get_task(&tid).unwrap();
        assert_eq!(task.status, TaskStatus::InProgress);
        assert_eq!(task.assigned_worker.as_deref(), Some("w1"));

        let out = vec!["out1.txt".to_string()];
        assert!(state.complete_task(&tid, out.clone()));
        let task = state.get_task(&tid).unwrap();
        assert_eq!(task.status, TaskStatus::Completed);
        assert_eq!(task.output_files, out);
    }

    #[test]
    fn test_fail_task_resets_to_idle() {
        let state = CoordinatorState::new();
        state.create_job("job1", 1, "/output", "mapper", "reducer");
        let tid = state.create_map_task("job1", "input.txt", 0, 100);

        state.assign_task(&tid, "w1");
        assert!(state.fail_task(&tid));

        let task = state.get_task(&tid).unwrap();
        assert_eq!(task.status, TaskStatus::Idle);
        assert!(task.assigned_worker.is_none());
    }

    #[test]
    fn test_all_maps_completed() {
        let state = CoordinatorState::new();
        state.create_job("job1", 1, "/output", "mapper", "reducer");
        let t1 = state.create_map_task("job1", "f1.txt", 0, 100);
        let t2 = state.create_map_task("job1", "f2.txt", 0, 100);

        assert!(!state.all_maps_completed("job1"));

        state.assign_task(&t1, "w1");
        state.complete_task(&t1, vec![]);
        assert!(!state.all_maps_completed("job1"));

        state.assign_task(&t2, "w1");
        state.complete_task(&t2, vec![]);
        assert!(state.all_maps_completed("job1"));
    }

    #[test]
    fn test_all_reduces_completed() {
        let state = CoordinatorState::new();
        state.create_job("job1", 2, "/output", "mapper", "reducer");
        let reduce_ids = state.create_reduce_tasks("job1");

        assert!(!state.all_reduces_completed("job1"));

        for tid in &reduce_ids {
            state.assign_task(tid, "w1");
            state.complete_task(tid, vec![]);
        }
        assert!(state.all_reduces_completed("job1"));
    }

    #[test]
    fn test_get_idle_task() {
        let state = CoordinatorState::new();
        state.create_job("job1", 1, "/output", "mapper", "reducer");
        let tid = state.create_map_task("job1", "input.txt", 0, 100);

        let idle = state.get_idle_task(TaskType::Map);
        assert_eq!(idle, Some(tid.clone()));

        // No idle reduce tasks yet
        assert_eq!(state.get_idle_task(TaskType::Reduce), None);

        // Assign the map task, no more idle map tasks
        state.assign_task(&tid, "w1");
        assert_eq!(state.get_idle_task(TaskType::Map), None);
    }

    #[test]
    fn test_set_task_intermediate_files() {
        let state = CoordinatorState::new();
        state.create_job("job1", 1, "/output", "mapper", "reducer");
        let tid = state.create_map_task("job1", "input.txt", 0, 100);

        let files = vec!["mr-0-0".to_string(), "mr-0-1".to_string()];
        state.set_task_intermediate_files(&tid, files.clone());

        let task = state.get_task(&tid).unwrap();
        assert_eq!(task.intermediate_files, files);
    }

    #[test]
    fn test_get_map_output_files() {
        let state = CoordinatorState::new();
        state.create_job("job1", 2, "/output", "mapper", "reducer");
        let t1 = state.create_map_task("job1", "f1.txt", 0, 100);
        let t2 = state.create_map_task("job1", "f2.txt", 0, 100);

        state.set_task_intermediate_files(&t1, vec!["a".to_string(), "b".to_string()]);
        state.set_task_intermediate_files(&t2, vec!["c".to_string(), "d".to_string()]);

        state.assign_task(&t1, "w1");
        state.complete_task(&t1, vec![]);
        state.assign_task(&t2, "w1");
        state.complete_task(&t2, vec![]);

        let files = state.get_map_output_files("job1");
        assert_eq!(files.len(), 2);
    }

    // ==================== C-1 + C-2 Bug Fix Tests ====================
    // Tests for the atomic claim_idle_task method that does not exist yet.
    // These tests MUST fail to compile (Red phase) until claim_idle_task
    // is implemented on CoordinatorState.

    #[test]
    fn test_claim_idle_task_basic() {
        // Given: A job with one idle map task
        let state = CoordinatorState::new();
        state.create_job("job1", 1, "/output", "mapper", "reducer");
        let task_id = state.create_map_task("job1", "input.txt", 0, 100);

        // When: claim_idle_task is called for Map tasks by worker "w1"
        let claimed = state.claim_idle_task(TaskType::Map, "w1");

        // Then: It returns Some(task_id) and the task is InProgress with assigned_worker="w1"
        assert_eq!(claimed, Some(task_id.clone()));

        let task = state.get_task(&task_id).unwrap();
        assert_eq!(task.status, TaskStatus::InProgress);
        assert_eq!(task.assigned_worker.as_deref(), Some("w1"));
    }

    #[test]
    fn test_claim_idle_task_returns_none_when_no_idle() {
        // Given: No tasks exist at all
        let state = CoordinatorState::new();

        // When: claim_idle_task is called
        let claimed = state.claim_idle_task(TaskType::Map, "w1");

        // Then: It returns None
        assert_eq!(claimed, None);
    }

    // ==================== H-1 Bug Fix Tests ====================
    // Tests for CAS-based transition_job_status that prevents duplicate
    // reduce task creation when multiple threads race on Map→Reduce transition.

    #[test]
    fn test_transition_job_status_succeeds() {
        let state = CoordinatorState::new();
        state.create_job("job1", 2, "/output", "mapper", "reducer");
        state.update_job_status("job1", JobStatus::MapPhase);

        // CAS: MapPhase -> ReducePhase should succeed
        assert!(state.transition_job_status("job1", JobStatus::MapPhase, JobStatus::ReducePhase));
        assert_eq!(state.get_job_status("job1"), Some(JobStatus::ReducePhase));
    }

    #[test]
    fn test_transition_job_status_fails_wrong_expected() {
        let state = CoordinatorState::new();
        state.create_job("job1", 2, "/output", "mapper", "reducer");
        state.update_job_status("job1", JobStatus::MapPhase);

        // CAS: Pending -> ReducePhase should fail (actual is MapPhase)
        assert!(!state.transition_job_status("job1", JobStatus::Pending, JobStatus::ReducePhase));
        assert_eq!(state.get_job_status("job1"), Some(JobStatus::MapPhase));
    }

    #[test]
    fn test_concurrent_map_reduce_transition_no_duplicates() {
        use std::thread;

        let state = Arc::new(CoordinatorState::new());
        state.create_job("job1", 3, "/output", "mapper", "reducer");
        state.update_job_status("job1", JobStatus::MapPhase);

        // Spawn 2 threads that both try CAS transition + create reduce tasks
        let handles: Vec<_> = (0..2)
            .map(|_| {
                let s = Arc::clone(&state);
                thread::spawn(move || {
                    if s.transition_job_status("job1", JobStatus::MapPhase, JobStatus::ReducePhase)
                    {
                        s.create_reduce_tasks("job1");
                        true
                    } else {
                        false
                    }
                })
            })
            .collect();

        let results: Vec<bool> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        let success_count = results.iter().filter(|&&r| r).count();

        // Exactly 1 thread should succeed
        assert_eq!(success_count, 1, "Exactly one thread should win the CAS");

        // Reduce tasks should be created exactly num_reduce times (3)
        let job = state.get_job("job1").unwrap();
        assert_eq!(
            job.reduce_tasks.len(),
            3,
            "Should have exactly 3 reduce tasks, not duplicates"
        );
    }

    #[test]
    fn test_coordinator_state_default() {
        let state = CoordinatorState::default();
        assert!(state.workers.is_empty());
        assert!(state.jobs.is_empty());
        assert!(state.tasks.is_empty());
    }

    #[test]
    fn test_claim_idle_task_concurrent_no_double_assign() {
        // Given: A job with exactly one idle map task
        let state = Arc::new(CoordinatorState::new());
        state.create_job("job1", 1, "/output", "mapper", "reducer");
        let _task_id = state.create_map_task("job1", "input.txt", 0, 100);

        // When: Two threads race to claim the same task
        let state1 = Arc::clone(&state);
        let state2 = Arc::clone(&state);

        let handle1 = std::thread::spawn(move || state1.claim_idle_task(TaskType::Map, "w1"));
        let handle2 = std::thread::spawn(move || state2.claim_idle_task(TaskType::Map, "w2"));

        let result1 = handle1.join().unwrap();
        let result2 = handle2.join().unwrap();

        // Then: Exactly one thread succeeds (Some) and the other fails (None)
        let results: Vec<Option<String>> = vec![result1, result2];
        let some_count = results.iter().filter(|r| r.is_some()).count();
        let none_count = results.iter().filter(|r| r.is_none()).count();

        assert_eq!(some_count, 1, "Exactly one thread should claim the task");
        assert_eq!(none_count, 1, "Exactly one thread should get None");
    }
}
