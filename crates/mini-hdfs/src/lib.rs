pub mod client;
pub mod datanode;
pub mod namenode;

pub mod proto {
    tonic::include_proto!("hdfs");
}

pub use client::{FileEntry, HdfsClient};
