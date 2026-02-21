use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CoordinatorConfig {
    pub address: String,
    pub port: u16,
    pub heartbeat_timeout_secs: u64,
    pub task_timeout_secs: u64,
}

impl Default for CoordinatorConfig {
    fn default() -> Self {
        Self {
            address: "127.0.0.1".to_string(),
            port: 50051,
            heartbeat_timeout_secs: 10,
            task_timeout_secs: 60,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerConfig {
    pub coordinator_address: String,
    pub worker_address: String,
    pub worker_port: u16,
    pub intermediate_dir: String,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            coordinator_address: "http://127.0.0.1:50051".to_string(),
            worker_address: "127.0.0.1".to_string(),
            worker_port: 0,
            intermediate_dir: "/tmp/mini-hadoop/intermediate".to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobConfig {
    pub num_reduce: u32,
    pub input_files: Vec<String>,
    pub output_dir: String,
}

impl Default for JobConfig {
    fn default() -> Self {
        Self {
            num_reduce: 3,
            input_files: Vec::new(),
            output_dir: "/tmp/mini-hadoop/output".to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_coordinator_config_default() {
        let config = CoordinatorConfig::default();
        assert_eq!(config.address, "127.0.0.1");
        assert_eq!(config.port, 50051);
        assert_eq!(config.heartbeat_timeout_secs, 10);
        assert_eq!(config.task_timeout_secs, 60);
    }

    #[test]
    fn test_worker_config_default() {
        let config = WorkerConfig::default();
        assert_eq!(config.coordinator_address, "http://127.0.0.1:50051");
        assert_eq!(config.worker_port, 0);
    }

    #[test]
    fn test_job_config_default() {
        let config = JobConfig::default();
        assert_eq!(config.num_reduce, 3);
        assert!(config.input_files.is_empty());
    }

    #[test]
    fn test_coordinator_config_serialization() {
        let config = CoordinatorConfig::default();
        let json = serde_json::to_string(&config).unwrap();
        let deserialized: CoordinatorConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.port, config.port);
    }

    #[test]
    fn test_job_config_custom() {
        let config = JobConfig {
            num_reduce: 5,
            input_files: vec!["file1.txt".to_string(), "file2.txt".to_string()],
            output_dir: "/output".to_string(),
        };
        assert_eq!(config.num_reduce, 5);
        assert_eq!(config.input_files.len(), 2);
    }
}
