pub mod context;
pub mod dag;
pub mod executor;
pub mod rdd;
pub mod scheduler;

pub mod proto {
    tonic::include_proto!("spark");
}
