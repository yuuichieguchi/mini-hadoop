use thiserror::Error;

#[derive(Error, Debug)]
pub enum MiniHadoopError {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Serialization error: {0}")]
    Serialization(String),

    #[error("Task error: {0}")]
    Task(String),

    #[error("Worker error: {0}")]
    Worker(String),

    #[error("Job error: {0}")]
    Job(String),

    #[error("Partition error: {0}")]
    Partition(String),

    #[error("Not found: {0}")]
    NotFound(String),

    #[error("Already exists: {0}")]
    AlreadyExists(String),

    #[error("Timeout: {0}")]
    Timeout(String),

    #[error("gRPC error: {0}")]
    Grpc(String),
}

pub type Result<T> = std::result::Result<T, MiniHadoopError>;
