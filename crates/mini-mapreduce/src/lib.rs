pub mod job;
pub mod partition;
pub mod coordinator;
pub mod worker;

pub mod proto {
    tonic::include_proto!("mapreduce");
}
