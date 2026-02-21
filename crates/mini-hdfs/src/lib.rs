pub mod namenode;
pub mod datanode;
pub mod client;

pub mod proto {
    tonic::include_proto!("hdfs");
}
