use std::time::Instant;

#[derive(Debug, Clone)]
pub struct FileInfo {
    pub path: String,
    pub size: u64,
    pub block_ids: Vec<String>,
    pub replication_factor: u32,
    pub block_size: u64,
    pub is_directory: bool,
}

#[derive(Debug, Clone)]
pub struct BlockInfo {
    pub block_id: String,
    pub file_path: String,
    pub size: u64,
    pub datanode_ids: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct DataNodeInfo {
    pub datanode_id: String,
    pub address: String,
    pub available_space: u64,
    pub last_heartbeat: Instant,
    pub block_ids: Vec<String>,
}
