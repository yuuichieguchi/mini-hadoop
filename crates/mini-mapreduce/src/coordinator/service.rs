use std::sync::Arc;
use std::time::Duration;

use tonic::{Request, Response, Status};

use crate::coordinator::scheduler::{Scheduler, TaskAssignment};
use crate::proto::map_reduce_service_server::MapReduceService;
use crate::proto::request_task_response::Task as ProtoTask;
use crate::proto::*;

pub struct MapReduceServiceImpl {
    pub scheduler: Arc<Scheduler>,
}

impl MapReduceServiceImpl {
    pub fn new(scheduler: Arc<Scheduler>) -> Self {
        Self { scheduler }
    }

    pub async fn start_heartbeat_monitor(
        scheduler: Arc<Scheduler>,
        timeout: Duration,
        interval: Duration,
    ) {
        loop {
            tokio::time::sleep(interval).await;
            scheduler.check_stale_workers(timeout);
        }
    }
}

#[tonic::async_trait]
impl MapReduceService for MapReduceServiceImpl {
    async fn register_worker(
        &self,
        request: Request<RegisterWorkerRequest>,
    ) -> Result<Response<RegisterWorkerResponse>, Status> {
        let req = request.into_inner();
        self.scheduler
            .state
            .register_worker(&req.worker_id, &req.address);
        Ok(Response::new(RegisterWorkerResponse { success: true }))
    }

    async fn request_task(
        &self,
        request: Request<RequestTaskRequest>,
    ) -> Result<Response<RequestTaskResponse>, Status> {
        let req = request.into_inner();
        let assignment = self.scheduler.assign_task(&req.worker_id);

        let task = match assignment {
            TaskAssignment::Map {
                task_id,
                job_id,
                input_file,
                offset,
                length,
                num_reduce,
            } => ProtoTask::MapTask(MapTask {
                task_id,
                job_id,
                input_file,
                offset: offset as i64,
                length: length as i64,
                num_reduce,
            }),
            TaskAssignment::Reduce {
                task_id,
                job_id,
                reduce_index,
                intermediate_files,
                output_dir,
            } => ProtoTask::ReduceTask(ReduceTask {
                task_id,
                job_id,
                reduce_index,
                intermediate_files,
                output_dir,
            }),
            TaskAssignment::None => ProtoTask::NoTask(NoTask {}),
        };

        Ok(Response::new(RequestTaskResponse { task: Some(task) }))
    }

    async fn report_task_complete(
        &self,
        request: Request<ReportTaskCompleteRequest>,
    ) -> Result<Response<ReportTaskCompleteResponse>, Status> {
        let req = request.into_inner();
        if req.success {
            // Store intermediate files on the task before completing
            self.scheduler
                .state
                .set_task_intermediate_files(&req.task_id, req.output_files.clone());
            self.scheduler
                .complete_task(&req.task_id, req.output_files);
        } else {
            self.scheduler.fail_task(&req.task_id);
        }
        Ok(Response::new(ReportTaskCompleteResponse {
            acknowledged: true,
        }))
    }

    async fn heartbeat(
        &self,
        request: Request<HeartbeatRequest>,
    ) -> Result<Response<HeartbeatResponse>, Status> {
        let req = request.into_inner();
        let ok = self.scheduler.state.update_heartbeat(&req.worker_id);
        Ok(Response::new(HeartbeatResponse { ok }))
    }

    async fn submit_job(
        &self,
        request: Request<SubmitJobRequest>,
    ) -> Result<Response<SubmitJobResponse>, Status> {
        let req = request.into_inner();
        let job_id = self.scheduler.submit_job(
            req.input_files,
            req.output_dir,
            req.num_reduce,
            req.mapper_id,
            req.reducer_id,
        );
        Ok(Response::new(SubmitJobResponse {
            job_id,
            accepted: true,
        }))
    }

    async fn get_job_status(
        &self,
        request: Request<GetJobStatusRequest>,
    ) -> Result<Response<GetJobStatusResponse>, Status> {
        let req = request.into_inner();
        let (status, progress) = match self.scheduler.state.get_job_status(&req.job_id) {
            Some(mini_common::types::JobStatus::Pending) => (JobStatus::Pending as i32, 0.0),
            Some(mini_common::types::JobStatus::MapPhase) => (JobStatus::MapPhase as i32, 0.25),
            Some(mini_common::types::JobStatus::ReducePhase) => {
                (JobStatus::ReducePhase as i32, 0.5)
            }
            Some(mini_common::types::JobStatus::Completed) => {
                (JobStatus::Completed as i32, 1.0)
            }
            Some(mini_common::types::JobStatus::Failed) => (JobStatus::Failed as i32, 0.0),
            None => (JobStatus::Unknown as i32, 0.0),
        };

        Ok(Response::new(GetJobStatusResponse {
            job_id: req.job_id,
            status,
            progress,
            error_message: String::new(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordinator::state::CoordinatorState;
    use crate::proto::map_reduce_service_server::MapReduceService;
    use std::fs;
    use tempfile::TempDir;

    fn setup_service() -> (MapReduceServiceImpl, TempDir) {
        let state = Arc::new(CoordinatorState::new());
        let scheduler = Arc::new(Scheduler::new(state));
        let service = MapReduceServiceImpl::new(scheduler);
        let dir = TempDir::new().unwrap();
        (service, dir)
    }

    #[tokio::test]
    async fn test_register_worker() {
        let (service, _dir) = setup_service();
        let resp = service
            .register_worker(Request::new(RegisterWorkerRequest {
                worker_id: "w1".to_string(),
                address: "127.0.0.1:8001".to_string(),
            }))
            .await
            .unwrap();
        assert!(resp.into_inner().success);
        assert!(service.scheduler.state.workers.contains_key("w1"));
    }

    #[tokio::test]
    async fn test_submit_and_get_job_status() {
        let (service, dir) = setup_service();
        let input = dir.path().join("input.txt");
        fs::write(&input, "hello world\n").unwrap();

        let resp = service
            .submit_job(Request::new(SubmitJobRequest {
                job_name: "test".to_string(),
                input_files: vec![input.to_str().unwrap().to_string()],
                output_dir: "/output".to_string(),
                num_reduce: 1,
                mapper_id: "wc_mapper".to_string(),
                reducer_id: "wc_reducer".to_string(),
            }))
            .await
            .unwrap();
        let job_id = resp.into_inner().job_id;

        let status_resp = service
            .get_job_status(Request::new(GetJobStatusRequest {
                job_id: job_id.clone(),
            }))
            .await
            .unwrap();
        assert_eq!(
            status_resp.into_inner().status,
            JobStatus::MapPhase as i32
        );
    }

    #[tokio::test]
    async fn test_request_task_returns_map() {
        let (service, dir) = setup_service();
        let input = dir.path().join("input.txt");
        fs::write(&input, "hello\n").unwrap();

        service
            .register_worker(Request::new(RegisterWorkerRequest {
                worker_id: "w1".to_string(),
                address: "127.0.0.1:8001".to_string(),
            }))
            .await
            .unwrap();

        service
            .submit_job(Request::new(SubmitJobRequest {
                job_name: "test".to_string(),
                input_files: vec![input.to_str().unwrap().to_string()],
                output_dir: "/output".to_string(),
                num_reduce: 1,
                mapper_id: "wc".to_string(),
                reducer_id: "wc".to_string(),
            }))
            .await
            .unwrap();

        let resp = service
            .request_task(Request::new(RequestTaskRequest {
                worker_id: "w1".to_string(),
            }))
            .await
            .unwrap();

        match resp.into_inner().task {
            Some(ProtoTask::MapTask(map_task)) => {
                assert_eq!(map_task.input_file, input.to_str().unwrap());
            }
            _ => panic!("Expected MapTask"),
        }
    }

    #[tokio::test]
    async fn test_heartbeat() {
        let (service, _dir) = setup_service();
        service
            .register_worker(Request::new(RegisterWorkerRequest {
                worker_id: "w1".to_string(),
                address: "127.0.0.1:8001".to_string(),
            }))
            .await
            .unwrap();

        let resp = service
            .heartbeat(Request::new(HeartbeatRequest {
                worker_id: "w1".to_string(),
            }))
            .await
            .unwrap();
        assert!(resp.into_inner().ok);

        let resp = service
            .heartbeat(Request::new(HeartbeatRequest {
                worker_id: "nonexistent".to_string(),
            }))
            .await
            .unwrap();
        assert!(!resp.into_inner().ok);
    }

    #[tokio::test]
    async fn test_report_task_complete() {
        let (service, dir) = setup_service();
        let input = dir.path().join("input.txt");
        fs::write(&input, "hello\n").unwrap();

        service
            .submit_job(Request::new(SubmitJobRequest {
                job_name: "test".to_string(),
                input_files: vec![input.to_str().unwrap().to_string()],
                output_dir: "/output".to_string(),
                num_reduce: 1,
                mapper_id: "wc".to_string(),
                reducer_id: "wc".to_string(),
            }))
            .await
            .unwrap();

        let resp = service
            .request_task(Request::new(RequestTaskRequest {
                worker_id: "w1".to_string(),
            }))
            .await
            .unwrap();

        let task_id = match resp.into_inner().task {
            Some(ProtoTask::MapTask(t)) => t.task_id,
            _ => panic!("Expected MapTask"),
        };

        let resp = service
            .report_task_complete(Request::new(ReportTaskCompleteRequest {
                worker_id: "w1".to_string(),
                task_id,
                success: true,
                output_files: vec!["f0".to_string()],
                error_message: String::new(),
            }))
            .await
            .unwrap();
        assert!(resp.into_inner().acknowledged);
    }
}
