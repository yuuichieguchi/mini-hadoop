use std::path::Path;

use mini_common::error::{MiniHadoopError, Result};

use crate::proto::data_node_service_client::DataNodeServiceClient;
use crate::proto::name_node_service_client::NameNodeServiceClient;
use crate::proto::{
    CreateFileRequest, DeleteFileRequest, GetBlockLocationsRequest, GetFileInfoRequest,
    ListDirectoryRequest, ReadBlockRequest, WriteBlockRequest,
};

/// A single entry returned by [`HdfsClient::ls`].
#[derive(Debug, Clone)]
pub struct FileEntry {
    pub name: String,
    pub is_directory: bool,
    pub size: u64,
}

/// Map a [`tonic::Status`] into [`MiniHadoopError::Grpc`].
fn grpc_err(e: tonic::Status) -> MiniHadoopError {
    MiniHadoopError::Grpc(e.to_string())
}

/// High-level HDFS client that wraps gRPC calls to NameNode and DataNode.
pub struct HdfsClient {
    namenode: NameNodeServiceClient<tonic::transport::Channel>,
}

impl HdfsClient {
    /// Connect to a NameNode at the given address (e.g. `"http://127.0.0.1:9000"`).
    ///
    /// Uses eager connection so that unreachable addresses fail immediately.
    pub async fn connect(namenode_addr: &str) -> Result<Self> {
        let channel = tonic::transport::Endpoint::from_shared(namenode_addr.to_string())
            .map_err(|e| MiniHadoopError::Grpc(e.to_string()))?
            .connect()
            .await
            .map_err(|e| MiniHadoopError::Grpc(e.to_string()))?;
        let namenode = NameNodeServiceClient::new(channel);
        Ok(Self { namenode })
    }

    /// Upload a local file to the given HDFS path.
    ///
    /// **Note:** The entire file is read into memory before streaming to the
    /// DataNode, so the practical size limit is the available RAM.
    ///
    /// Defaults used for simplicity: `replication_factor = 1`, `block_size = 64 MB`.
    pub async fn put(&self, local_path: &Path, hdfs_path: &str) -> Result<()> {
        let data = tokio::fs::read(local_path).await?;

        let create_resp = self
            .namenode
            .clone()
            .create_file(tonic::Request::new(CreateFileRequest {
                path: hdfs_path.to_string(),
                replication_factor: 1,
                block_size: 64 * 1024 * 1024,
            }))
            .await
            .map_err(grpc_err)?;

        let placements = create_resp.into_inner().placements;

        for placement in &placements {
            let dn_addr = placement.datanode_addresses.first()
                .ok_or_else(|| MiniHadoopError::Grpc(format!(
                    "no datanode address for block {}", placement.block_id
                )))?;

            let mut dn_client = DataNodeServiceClient::connect(dn_addr.clone())
                .await
                .map_err(|e| MiniHadoopError::Grpc(e.to_string()))?;

            let block_id = placement.block_id.clone();
            let chunks: Vec<WriteBlockRequest> = if data.is_empty() {
                vec![WriteBlockRequest {
                    block_id,
                    data: vec![],
                }]
            } else {
                data.chunks(64 * 1024)
                    .enumerate()
                    .map(|(i, chunk)| WriteBlockRequest {
                        block_id: if i == 0 {
                            block_id.clone()
                        } else {
                            String::new()
                        },
                        data: chunk.to_vec(),
                    })
                    .collect()
            };

            let stream = tokio_stream::iter(chunks);
            dn_client
                .write_block(tonic::Request::new(stream))
                .await
                .map_err(grpc_err)?;
        }

        Ok(())
    }

    /// Download an HDFS file to a local path.
    pub async fn get(&self, hdfs_path: &str, local_path: &Path) -> Result<()> {
        let file_info = self
            .namenode
            .clone()
            .get_file_info(tonic::Request::new(GetFileInfoRequest {
                path: hdfs_path.to_string(),
            }))
            .await
            .map_err(grpc_err)?
            .into_inner();

        let locations = self
            .namenode
            .clone()
            .get_block_locations(tonic::Request::new(GetBlockLocationsRequest {
                block_ids: file_info.block_ids,
            }))
            .await
            .map_err(grpc_err)?
            .into_inner();

        let mut all_data = Vec::new();
        for loc in &locations.locations {
            let dn_addr = loc.datanode_addresses.first()
                .ok_or_else(|| MiniHadoopError::Grpc(format!(
                    "no datanode address for block {}", loc.block_id
                )))?;

            let mut dn_client = DataNodeServiceClient::connect(dn_addr.clone())
                .await
                .map_err(|e| MiniHadoopError::Grpc(e.to_string()))?;

            let mut stream = dn_client
                .read_block(tonic::Request::new(ReadBlockRequest {
                    block_id: loc.block_id.clone(),
                    offset: 0,
                    length: 0,
                }))
                .await
                .map_err(grpc_err)?
                .into_inner();

            while let Some(chunk) = stream
                .message()
                .await
                .map_err(grpc_err)?
            {
                all_data.extend_from_slice(&chunk.data);
            }
        }

        tokio::fs::write(local_path, &all_data).await?;
        Ok(())
    }

    /// List entries under the given HDFS directory path.
    pub async fn ls(&self, hdfs_path: &str) -> Result<Vec<FileEntry>> {
        let resp = self
            .namenode
            .clone()
            .list_directory(tonic::Request::new(ListDirectoryRequest {
                path: hdfs_path.to_string(),
            }))
            .await
            .map_err(grpc_err)?;

        let entries = resp
            .into_inner()
            .entries
            .into_iter()
            .map(|e| FileEntry {
                name: e.name,
                is_directory: e.is_directory,
                size: e.size,
            })
            .collect();

        Ok(entries)
    }

    /// Remove a file at the given HDFS path.
    /// Returns `true` if the file was deleted, `false` if it did not exist.
    pub async fn rm(&self, hdfs_path: &str) -> Result<bool> {
        let resp = self
            .namenode
            .clone()
            .delete_file(tonic::Request::new(DeleteFileRequest {
                path: hdfs_path.to_string(),
            }))
            .await;

        match resp {
            Ok(r) => Ok(r.into_inner().success),
            Err(status) if status.code() == tonic::Code::NotFound => Ok(false),
            Err(e) => Err(grpc_err(e)),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio::net::TcpListener;

    use crate::datanode::service::DataNodeServiceImpl;
    use crate::datanode::storage::BlockStorage;
    use crate::namenode::service::NameNodeServiceImpl;
    use crate::namenode::state::NameNodeState;
    use crate::proto::data_node_service_server::DataNodeServiceServer;
    use crate::proto::name_node_service_server::NameNodeServiceServer;
    use crate::proto::{DataNodeHeartbeatRequest, name_node_service_client::NameNodeServiceClient};

    use super::HdfsClient;

    // ==================== Test Helper ====================

    /// Spin up an in-process NameNode + DataNode gRPC cluster for integration tests.
    ///
    /// 1. Binds NameNode server to `127.0.0.1:0` (OS-assigned random port).
    /// 2. Binds DataNode server to `127.0.0.1:0`.
    /// 3. Starts both servers as background tasks.
    /// 4. Registers the DataNode with the NameNode via a heartbeat RPC.
    ///
    /// Returns `(namenode_addr, datanode_addr, temp_dir)`.
    /// The `temp_dir` must be kept alive for the duration of the test so block
    /// storage is not cleaned up prematurely.
    async fn setup_cluster() -> (String, String, tempfile::TempDir) {
        // --- NameNode ---
        let nn_state = Arc::new(NameNodeState::new());
        let nn_service = NameNodeServiceImpl::new(Arc::clone(&nn_state));

        let nn_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("failed to bind NameNode listener");
        let nn_addr = nn_listener.local_addr().unwrap();
        let nn_addr_str = format!("http://127.0.0.1:{}", nn_addr.port());

        let nn_incoming = tokio_stream::wrappers::TcpListenerStream::new(nn_listener);
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(NameNodeServiceServer::new(nn_service))
                .serve_with_incoming(nn_incoming)
                .await
                .expect("NameNode server failed");
        });

        // --- DataNode ---
        let temp_dir = tempfile::TempDir::new().expect("failed to create temp dir");
        let storage = Arc::new(
            BlockStorage::new(temp_dir.path().to_path_buf()).expect("failed to create BlockStorage"),
        );
        let dn_service = DataNodeServiceImpl::new(storage);

        let dn_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("failed to bind DataNode listener");
        let dn_addr = dn_listener.local_addr().unwrap();
        let dn_addr_str = format!("http://127.0.0.1:{}", dn_addr.port());

        let dn_incoming = tokio_stream::wrappers::TcpListenerStream::new(dn_listener);
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(DataNodeServiceServer::new(dn_service))
                .serve_with_incoming(dn_incoming)
                .await
                .expect("DataNode server failed");
        });

        // Give servers a moment to start accepting connections
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        // --- Register DataNode with NameNode via heartbeat ---
        let mut nn_client = NameNodeServiceClient::connect(nn_addr_str.clone())
            .await
            .expect("failed to connect to NameNode for heartbeat registration");

        nn_client
            .data_node_heartbeat(tonic::Request::new(DataNodeHeartbeatRequest {
                datanode_id: "dn-test-0".to_string(),
                address: dn_addr_str.clone(),
                available_space: 10_000_000_000, // 10 GB
            }))
            .await
            .expect("heartbeat registration should succeed");

        (nn_addr_str, dn_addr_str, temp_dir)
    }

    // ==================== Happy Path ====================

    #[tokio::test]
    async fn test_connect_invalid_address() {
        // Given: An address where no server is running
        let bad_addr = "http://127.0.0.1:1";

        // When: Attempting to connect
        let result = HdfsClient::connect(bad_addr).await;

        // Then: Should fail with an error
        assert!(
            result.is_err(),
            "Connecting to an invalid address should return an error"
        );
    }

    #[tokio::test]
    async fn test_put_and_get_roundtrip() {
        // Given: A running cluster and a local file with known contents
        let (nn_addr, _dn_addr, _temp_dir) = setup_cluster().await;
        let client = HdfsClient::connect(&nn_addr)
            .await
            .expect("should connect to NameNode");

        let local_dir = tempfile::TempDir::new().unwrap();
        let src_path = local_dir.path().join("input.txt");
        let dst_path = local_dir.path().join("output.txt");
        let content = b"Hello, mini-HDFS! This is a round-trip test.";
        std::fs::write(&src_path, content).expect("failed to write local source file");

        // When: Putting the file to HDFS and getting it back
        client
            .put(&src_path, "/test/roundtrip.txt")
            .await
            .expect("put should succeed");

        client
            .get("/test/roundtrip.txt", &dst_path)
            .await
            .expect("get should succeed");

        // Then: The downloaded content matches the original
        let downloaded = std::fs::read(&dst_path).expect("failed to read downloaded file");
        assert_eq!(
            downloaded, content,
            "Downloaded file content should match the original"
        );
    }

    #[tokio::test]
    async fn test_ls_after_put() {
        // Given: A running cluster with two files uploaded to /data/
        let (nn_addr, _dn_addr, _temp_dir) = setup_cluster().await;
        let client = HdfsClient::connect(&nn_addr)
            .await
            .expect("should connect to NameNode");

        let local_dir = tempfile::TempDir::new().unwrap();
        let file_a = local_dir.path().join("a.txt");
        let file_b = local_dir.path().join("b.txt");
        std::fs::write(&file_a, b"file a content").unwrap();
        std::fs::write(&file_b, b"file b content").unwrap();

        client
            .put(&file_a, "/data/a.txt")
            .await
            .expect("put a.txt should succeed");
        client
            .put(&file_b, "/data/b.txt")
            .await
            .expect("put b.txt should succeed");

        // When: Listing the /data/ directory
        let entries = client
            .ls("/data/")
            .await
            .expect("ls should succeed");

        // Then: Should contain exactly 2 entries
        assert_eq!(
            entries.len(),
            2,
            "ls /data/ should return 2 entries, got {}",
            entries.len()
        );

        let names: Vec<&str> = entries.iter().map(|e| e.name.as_str()).collect();
        assert!(
            names.iter().any(|n| n.contains("a.txt")),
            "Should contain a.txt in listing, got: {:?}",
            names
        );
        assert!(
            names.iter().any(|n| n.contains("b.txt")),
            "Should contain b.txt in listing, got: {:?}",
            names
        );
    }

    #[tokio::test]
    async fn test_rm_file() {
        // Given: A running cluster with a file uploaded
        let (nn_addr, _dn_addr, _temp_dir) = setup_cluster().await;
        let client = HdfsClient::connect(&nn_addr)
            .await
            .expect("should connect to NameNode");

        let local_dir = tempfile::TempDir::new().unwrap();
        let src_path = local_dir.path().join("to_delete.txt");
        std::fs::write(&src_path, b"delete me").unwrap();

        client
            .put(&src_path, "/data/to_delete.txt")
            .await
            .expect("put should succeed");

        // When: Removing the file
        let removed = client
            .rm("/data/to_delete.txt")
            .await
            .expect("rm should succeed");

        // Then: rm returns true and the file no longer appears in ls
        assert!(removed, "rm should return true for an existing file");

        let entries = client
            .ls("/data/")
            .await
            .expect("ls should succeed after rm");
        assert!(
            entries.is_empty(),
            "Directory should be empty after rm, got {} entries",
            entries.len()
        );
    }

    // ==================== Error Handling ====================

    #[tokio::test]
    async fn test_get_nonexistent_file() {
        // Given: A running cluster with no files uploaded
        let (nn_addr, _dn_addr, _temp_dir) = setup_cluster().await;
        let client = HdfsClient::connect(&nn_addr)
            .await
            .expect("should connect to NameNode");

        let local_dir = tempfile::TempDir::new().unwrap();
        let dst_path = local_dir.path().join("should_not_exist.txt");

        // When: Attempting to get a file that does not exist
        let result = client.get("/nonexistent/file.txt", &dst_path).await;

        // Then: Should return an error
        assert!(
            result.is_err(),
            "Getting a non-existent file should return an error"
        );

        // And the local file should NOT have been created
        assert!(
            !dst_path.exists(),
            "Local destination file should not exist after a failed get"
        );
    }

    #[tokio::test]
    async fn test_rm_nonexistent_file() {
        // Given: A running cluster with no files uploaded
        let (nn_addr, _dn_addr, _temp_dir) = setup_cluster().await;
        let client = HdfsClient::connect(&nn_addr)
            .await
            .expect("should connect to NameNode");

        // When: Attempting to remove a file that does not exist
        let result = client.rm("/nonexistent/file.txt").await;

        // Then: Should either return false or return an error
        // Both are acceptable behaviors for removing a nonexistent file
        match result {
            Ok(deleted) => {
                assert!(
                    !deleted,
                    "rm of non-existent file should return false"
                );
            }
            Err(_) => {
                // Also acceptable: returning an error for non-existent file
            }
        }
    }
}
