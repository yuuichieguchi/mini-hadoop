use std::sync::Arc;

use mini_common::error::MiniHadoopError;
use tonic::{Request, Response, Status};

use crate::namenode::state::NameNodeState;
use crate::proto::name_node_service_server::NameNodeService;
use crate::proto::*;

pub struct NameNodeServiceImpl {
    state: Arc<NameNodeState>,
}

impl NameNodeServiceImpl {
    pub fn new(state: Arc<NameNodeState>) -> Self {
        Self { state }
    }
}

fn map_error_to_status(err: MiniHadoopError) -> Status {
    match err {
        MiniHadoopError::NotFound(msg) => Status::not_found(msg),
        MiniHadoopError::AlreadyExists(msg) => Status::already_exists(msg),
        other => Status::internal(other.to_string()),
    }
}

#[tonic::async_trait]
impl NameNodeService for NameNodeServiceImpl {
    async fn create_file(
        &self,
        request: Request<CreateFileRequest>,
    ) -> Result<Response<CreateFileResponse>, Status> {
        let req = request.into_inner();

        if req.path.is_empty() {
            return Err(Status::invalid_argument("path must not be empty"));
        }
        if req.block_size == 0 {
            return Err(Status::invalid_argument("block_size must be > 0"));
        }

        let result = self
            .state
            .create_file(&req.path, req.replication_factor, req.block_size)
            .map_err(|e| {
                if matches!(e, MiniHadoopError::NotFound(_)) {
                    return Status::unavailable("no datanodes available for block placement");
                }
                map_error_to_status(e)
            })?;

        let placements = result
            .into_iter()
            .map(|(block_id, datanode_addresses)| BlockPlacement {
                block_id,
                datanode_addresses,
            })
            .collect();

        Ok(Response::new(CreateFileResponse {
            success: true,
            placements,
        }))
    }

    async fn get_file_info(
        &self,
        request: Request<GetFileInfoRequest>,
    ) -> Result<Response<GetFileInfoResponse>, Status> {
        let req = request.into_inner();

        if req.path.is_empty() {
            return Err(Status::invalid_argument("path is empty"));
        }

        let info = self
            .state
            .get_file_info(&req.path)
            .map_err(map_error_to_status)?;

        Ok(Response::new(GetFileInfoResponse {
            path: info.path,
            size: info.size,
            replication_factor: info.replication_factor,
            block_ids: info.block_ids,
        }))
    }

    async fn list_directory(
        &self,
        request: Request<ListDirectoryRequest>,
    ) -> Result<Response<ListDirectoryResponse>, Status> {
        let req = request.into_inner();

        let files = self.state.list_directory(&req.path);

        let entries = files
            .into_iter()
            .map(|info| FileEntry {
                name: info.path,
                is_directory: info.is_directory,
                size: info.size,
            })
            .collect();

        Ok(Response::new(ListDirectoryResponse { entries }))
    }

    async fn delete_file(
        &self,
        request: Request<DeleteFileRequest>,
    ) -> Result<Response<DeleteFileResponse>, Status> {
        let req = request.into_inner();

        if req.path.is_empty() {
            return Err(Status::invalid_argument("path is empty"));
        }

        self.state
            .delete_file(&req.path)
            .map_err(map_error_to_status)?;

        Ok(Response::new(DeleteFileResponse { success: true }))
    }

    async fn get_block_locations(
        &self,
        request: Request<GetBlockLocationsRequest>,
    ) -> Result<Response<GetBlockLocationsResponse>, Status> {
        let req = request.into_inner();

        let result = self.state.get_block_locations(&req.block_ids);

        let locations = result
            .into_iter()
            .map(|(block_id, datanode_addresses)| BlockLocation {
                block_id,
                datanode_addresses,
            })
            .collect();

        Ok(Response::new(GetBlockLocationsResponse { locations }))
    }

    async fn report_blocks(
        &self,
        request: Request<ReportBlocksRequest>,
    ) -> Result<Response<ReportBlocksResponse>, Status> {
        let req = request.into_inner();

        if req.datanode_id.is_empty() {
            return Err(Status::invalid_argument("datanode_id is empty"));
        }

        let blocks_to_delete = self.state.report_blocks(&req.datanode_id, &req.block_ids);

        Ok(Response::new(ReportBlocksResponse {
            blocks_to_delete,
            // TODO: Implement block replication commands
            blocks_to_replicate: vec![],
        }))
    }

    async fn data_node_heartbeat(
        &self,
        request: Request<DataNodeHeartbeatRequest>,
    ) -> Result<Response<DataNodeHeartbeatResponse>, Status> {
        let req = request.into_inner();

        if req.datanode_id.is_empty() {
            return Err(Status::invalid_argument("datanode_id is empty"));
        }
        if req.address.is_empty() {
            return Err(Status::invalid_argument("address is empty"));
        }

        self.state
            .register_datanode(&req.datanode_id, &req.address, req.available_space);
        self.state.update_heartbeat(&req.datanode_id);

        Ok(Response::new(DataNodeHeartbeatResponse { ok: true }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::name_node_service_server::NameNodeService;

    // ==================== Helper ====================

    fn setup_service() -> NameNodeServiceImpl {
        let state = Arc::new(NameNodeState::new());
        NameNodeServiceImpl::new(state)
    }

    /// Register datanodes via heartbeat RPC so they are available for block placement.
    async fn register_datanodes_via_heartbeat(service: &NameNodeServiceImpl, count: usize) {
        for i in 0..count {
            service
                .data_node_heartbeat(Request::new(DataNodeHeartbeatRequest {
                    datanode_id: format!("dn-{i}"),
                    address: format!("127.0.0.1:{}", 50010 + i),
                    available_space: 1_000_000_000,
                }))
                .await
                .expect("heartbeat should succeed");
        }
    }

    // ==================== Happy Path ====================

    #[tokio::test]
    async fn test_create_file_success() {
        // Given: A NameNodeServiceImpl with registered datanodes
        let service = setup_service();
        register_datanodes_via_heartbeat(&service, 3).await;

        // When: Creating a file via gRPC
        let resp = service
            .create_file(Request::new(CreateFileRequest {
                path: "/data/test.txt".to_string(),
                replication_factor: 2,
                block_size: 64 * 1024 * 1024,
            }))
            .await
            .expect("create_file should succeed");

        // Then: Response indicates success with block placements
        let inner = resp.into_inner();
        assert!(inner.success, "CreateFileResponse.success should be true");
        assert!(
            !inner.placements.is_empty(),
            "Should have at least one block placement"
        );
        for placement in &inner.placements {
            assert!(!placement.block_id.is_empty(), "Block ID must not be empty");
            assert!(
                !placement.datanode_addresses.is_empty(),
                "Each placement should have datanode addresses"
            );
        }
    }

    #[tokio::test]
    async fn test_get_file_info_success() {
        // Given: A file has been created
        let service = setup_service();
        register_datanodes_via_heartbeat(&service, 3).await;
        service
            .create_file(Request::new(CreateFileRequest {
                path: "/data/test.txt".to_string(),
                replication_factor: 2,
                block_size: 64 * 1024 * 1024,
            }))
            .await
            .expect("create_file should succeed");

        // When: Getting file info via gRPC
        let resp = service
            .get_file_info(Request::new(GetFileInfoRequest {
                path: "/data/test.txt".to_string(),
            }))
            .await
            .expect("get_file_info should succeed");

        // Then: Response contains correct file metadata
        let inner = resp.into_inner();
        assert_eq!(inner.path, "/data/test.txt");
        assert_eq!(inner.replication_factor, 2);
        assert!(
            !inner.block_ids.is_empty(),
            "File should have at least one block"
        );
    }

    #[tokio::test]
    async fn test_list_directory_success() {
        // Given: Multiple files under /data/
        let service = setup_service();
        register_datanodes_via_heartbeat(&service, 3).await;
        service
            .create_file(Request::new(CreateFileRequest {
                path: "/data/a.txt".to_string(),
                replication_factor: 2,
                block_size: 64 * 1024 * 1024,
            }))
            .await
            .unwrap();
        service
            .create_file(Request::new(CreateFileRequest {
                path: "/data/b.txt".to_string(),
                replication_factor: 2,
                block_size: 64 * 1024 * 1024,
            }))
            .await
            .unwrap();
        service
            .create_file(Request::new(CreateFileRequest {
                path: "/other/c.txt".to_string(),
                replication_factor: 2,
                block_size: 64 * 1024 * 1024,
            }))
            .await
            .unwrap();

        // When: Listing /data/ directory via gRPC
        let resp = service
            .list_directory(Request::new(ListDirectoryRequest {
                path: "/data/".to_string(),
            }))
            .await
            .expect("list_directory should succeed");

        // Then: Returns exactly the 2 files under /data/
        let inner = resp.into_inner();
        assert_eq!(
            inner.entries.len(),
            2,
            "Should list 2 files under /data/, got {}",
            inner.entries.len()
        );
    }

    #[tokio::test]
    async fn test_delete_file_success() {
        // Given: A file exists
        let service = setup_service();
        register_datanodes_via_heartbeat(&service, 3).await;
        service
            .create_file(Request::new(CreateFileRequest {
                path: "/data/test.txt".to_string(),
                replication_factor: 2,
                block_size: 64 * 1024 * 1024,
            }))
            .await
            .unwrap();

        // When: Deleting the file via gRPC
        let resp = service
            .delete_file(Request::new(DeleteFileRequest {
                path: "/data/test.txt".to_string(),
            }))
            .await
            .expect("delete_file should succeed");

        // Then: Response indicates success
        assert!(resp.into_inner().success, "DeleteFileResponse.success should be true");

        // And: Getting the deleted file returns NotFound
        let result = service
            .get_file_info(Request::new(GetFileInfoRequest {
                path: "/data/test.txt".to_string(),
            }))
            .await;
        assert!(result.is_err(), "Deleted file should not be found");
        assert_eq!(
            result.unwrap_err().code(),
            tonic::Code::NotFound,
            "Should return NotFound status"
        );
    }

    #[tokio::test]
    async fn test_get_block_locations_success() {
        // Given: A file has been created with blocks
        let service = setup_service();
        register_datanodes_via_heartbeat(&service, 3).await;
        let create_resp = service
            .create_file(Request::new(CreateFileRequest {
                path: "/data/test.txt".to_string(),
                replication_factor: 2,
                block_size: 64 * 1024 * 1024,
            }))
            .await
            .unwrap();

        let block_ids: Vec<String> = create_resp
            .into_inner()
            .placements
            .iter()
            .map(|p| p.block_id.clone())
            .collect();

        // When: Getting block locations via gRPC
        let resp = service
            .get_block_locations(Request::new(GetBlockLocationsRequest {
                block_ids: block_ids.clone(),
            }))
            .await
            .expect("get_block_locations should succeed");

        // Then: Each block has datanode locations
        let inner = resp.into_inner();
        assert_eq!(inner.locations.len(), block_ids.len());
        for loc in &inner.locations {
            assert!(!loc.block_id.is_empty());
            assert!(
                !loc.datanode_addresses.is_empty(),
                "Each block should have datanode addresses"
            );
        }
    }

    #[tokio::test]
    async fn test_heartbeat_success() {
        // Given: A fresh NameNodeServiceImpl
        let service = setup_service();

        // When: Sending a heartbeat via gRPC
        let resp = service
            .data_node_heartbeat(Request::new(DataNodeHeartbeatRequest {
                datanode_id: "dn-0".to_string(),
                address: "127.0.0.1:50010".to_string(),
                available_space: 1_000_000_000,
            }))
            .await
            .expect("heartbeat should succeed");

        // Then: Response indicates ok
        assert!(resp.into_inner().ok, "DataNodeHeartbeatResponse.ok should be true");
    }

    // ==================== Error Handling ====================

    #[tokio::test]
    async fn test_create_file_empty_path_rejected() {
        // Given: A NameNodeServiceImpl
        let service = setup_service();
        register_datanodes_via_heartbeat(&service, 3).await;

        // When: Creating a file with empty path
        let result = service
            .create_file(Request::new(CreateFileRequest {
                path: String::new(),
                replication_factor: 2,
                block_size: 64 * 1024 * 1024,
            }))
            .await;

        // Then: Returns InvalidArgument status
        assert!(result.is_err(), "Empty path should be rejected");
        assert_eq!(
            result.unwrap_err().code(),
            tonic::Code::InvalidArgument,
            "Should return InvalidArgument for empty path"
        );
    }

    #[tokio::test]
    async fn test_create_file_zero_block_size_rejected() {
        // Given: A NameNodeServiceImpl
        let service = setup_service();
        register_datanodes_via_heartbeat(&service, 3).await;

        // When: Creating a file with zero block_size
        let result = service
            .create_file(Request::new(CreateFileRequest {
                path: "/data/test.txt".to_string(),
                replication_factor: 2,
                block_size: 0,
            }))
            .await;

        // Then: Returns InvalidArgument status
        assert!(result.is_err(), "Zero block_size should be rejected");
        assert_eq!(
            result.unwrap_err().code(),
            tonic::Code::InvalidArgument,
            "Should return InvalidArgument for zero block_size"
        );
    }

    #[tokio::test]
    async fn test_get_file_info_not_found() {
        // Given: A NameNodeServiceImpl with no files
        let service = setup_service();

        // When: Getting info for a non-existent file
        let result = service
            .get_file_info(Request::new(GetFileInfoRequest {
                path: "/nonexistent/file.txt".to_string(),
            }))
            .await;

        // Then: Returns NotFound status
        assert!(result.is_err(), "Non-existent file should return error");
        assert_eq!(
            result.unwrap_err().code(),
            tonic::Code::NotFound,
            "Should return NotFound for non-existent file"
        );
    }
}
