pub mod coordinator;
pub mod job;
pub mod partition;
pub mod word_count;
pub mod worker;

pub mod proto {
    tonic::include_proto!("mapreduce");
}
