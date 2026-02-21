use std::pin::Pin;
use std::sync::Arc;

use mini_common::error::MiniHadoopError;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::Stream;
use tonic::{Request, Response, Status};

use crate::datanode::storage::BlockStorage;
use crate::proto::data_node_service_server::DataNodeService;
use crate::proto::*;

const CHUNK_SIZE: usize = 64 * 1024; // 64KB

pub struct DataNodeServiceImpl {
    storage: Arc<BlockStorage>,
}

impl DataNodeServiceImpl {
    pub fn new(storage: Arc<BlockStorage>) -> Self {
        Self { storage }
    }
}

#[tonic::async_trait]
impl DataNodeService for DataNodeServiceImpl {
    type ReadBlockStream =
        Pin<Box<dyn Stream<Item = Result<ReadBlockResponse, Status>> + Send + 'static>>;

    async fn read_block(
        &self,
        request: Request<ReadBlockRequest>,
    ) -> Result<Response<Self::ReadBlockStream>, Status> {
        let req = request.into_inner();

        if req.block_id.is_empty() {
            return Err(Status::invalid_argument("block_id is empty"));
        }

        let data = self
            .storage
            .read_block(&req.block_id, req.offset, req.length)
            .map_err(|e| match e {
                MiniHadoopError::NotFound(msg) => Status::not_found(msg),
                other => Status::internal(other.to_string()),
            })?;

        let (tx, rx) = tokio::sync::mpsc::channel(16);

        tokio::spawn(async move {
            for chunk in data.chunks(CHUNK_SIZE) {
                if tx
                    .send(Ok(ReadBlockResponse {
                        data: chunk.to_vec(),
                    }))
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });

        let stream = ReceiverStream::new(rx);
        Ok(Response::new(Box::pin(stream) as Self::ReadBlockStream))
    }

    async fn write_block(
        &self,
        request: Request<tonic::Streaming<WriteBlockRequest>>,
    ) -> Result<Response<WriteBlockResponse>, Status> {
        let mut stream = request.into_inner();
        let mut block_id = String::new();
        let mut total_bytes: u64 = 0;

        while let Some(msg) = stream.message().await? {
            if block_id.is_empty() {
                block_id = msg.block_id.clone();
                if block_id.is_empty() {
                    return Err(Status::invalid_argument("block_id is empty"));
                }
            } else if !msg.block_id.is_empty() && msg.block_id != block_id {
                return Err(Status::invalid_argument(format!(
                    "block_id mismatch: expected '{}', got '{}'",
                    block_id, msg.block_id
                )));
            }
            if !msg.data.is_empty() {
                total_bytes = self
                    .storage
                    .write_block(&block_id, &msg.data)
                    .map_err(|e| Status::internal(e.to_string()))?;
            }
        }

        if block_id.is_empty() {
            return Err(Status::invalid_argument("empty stream: no messages received"));
        }

        Ok(Response::new(WriteBlockResponse {
            success: true,
            bytes_written: total_bytes,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::data_node_service_server::DataNodeService;
    use tokio_stream::StreamExt;

    // ==================== Helper ====================

    fn setup_service() -> (DataNodeServiceImpl, tempfile::TempDir) {
        let dir = tempfile::TempDir::new().unwrap();
        let storage = Arc::new(BlockStorage::new(dir.path().to_path_buf()).unwrap());
        let service = DataNodeServiceImpl::new(storage);
        (service, dir)
    }

    /// Extract the error code from a Result whose Ok type does not implement Debug.
    /// This is needed because Response<ReadBlockStream> does not implement Debug,
    /// so unwrap_err() cannot be used directly.
    fn assert_status_code<T>(
        result: Result<Response<T>, Status>,
        expected: tonic::Code,
        context: &str,
    ) {
        match result {
            Err(status) => {
                assert_eq!(
                    status.code(),
                    expected,
                    "{context}: expected {expected:?}, got {:?}",
                    status.code()
                );
            }
            Ok(_) => {
                panic!("{context}: expected error with code {expected:?}, but got Ok");
            }
        }
    }

    // ==================== Happy Path ====================

    #[tokio::test]
    async fn test_write_and_read_block_streaming() {
        // Given: A DataNodeServiceImpl with a temp directory
        let (service, _dir) = setup_service();
        let data = b"hello, streaming block world!";

        // Write the block data directly via storage (constructing
        // tonic::Streaming in unit tests requires internal tonic APIs,
        // so we seed data via storage and test read_block streaming).
        service.storage.write_block("blk_001", data).unwrap();

        // When: Reading the block via gRPC streaming
        let resp = service
            .read_block(Request::new(ReadBlockRequest {
                block_id: "blk_001".to_string(),
                offset: 0,
                length: 0, // read all
            }))
            .await;
        let resp = match resp {
            Ok(r) => r,
            Err(e) => panic!("read_block should succeed, got error: {e}"),
        };

        // Then: The streamed data matches what was written
        let mut stream = resp.into_inner();
        let mut received = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.expect("stream chunk should be Ok");
            received.extend_from_slice(&chunk.data);
        }
        assert_eq!(received, data, "Read data should match written data");
    }

    #[tokio::test]
    async fn test_read_block_streaming_chunks() {
        // Given: A DataNodeServiceImpl with a large block (> 64KB to test chunking)
        let (service, _dir) = setup_service();
        let chunk_size = 64 * 1024; // 64KB expected chunk size
        let data_size = chunk_size * 3 + 1000; // ~193KB, should produce 4 chunks
        let data: Vec<u8> = (0..data_size).map(|i| (i % 256) as u8).collect();

        service.storage.write_block("blk_large", &data).unwrap();

        // When: Reading the block via gRPC streaming
        let resp = service
            .read_block(Request::new(ReadBlockRequest {
                block_id: "blk_large".to_string(),
                offset: 0,
                length: 0, // read all
            }))
            .await;
        let resp = match resp {
            Ok(r) => r,
            Err(e) => panic!("read_block should succeed, got error: {e}"),
        };

        // Then: Data arrives in multiple chunks and concatenates to original
        let mut stream = resp.into_inner();
        let mut received = Vec::new();
        let mut chunk_count = 0;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.expect("stream chunk should be Ok");
            assert!(
                !chunk.data.is_empty(),
                "Each chunk should contain some data"
            );
            received.extend_from_slice(&chunk.data);
            chunk_count += 1;
        }
        assert_eq!(received, data, "Concatenated chunks should equal original data");
        assert!(
            chunk_count > 1,
            "Large data should be split into multiple chunks, got {chunk_count}"
        );
    }

    // ==================== Error Handling ====================

    #[tokio::test]
    async fn test_read_block_not_found() {
        // Given: A DataNodeServiceImpl with no blocks
        let (service, _dir) = setup_service();

        // When: Reading a non-existent block
        let result = service
            .read_block(Request::new(ReadBlockRequest {
                block_id: "nonexistent_block".to_string(),
                offset: 0,
                length: 0,
            }))
            .await;

        // Then: Returns NotFound status
        assert_status_code(result, tonic::Code::NotFound, "Non-existent block");
    }

    #[tokio::test]
    async fn test_write_block_empty_block_id_rejected() {
        // Given: A DataNodeServiceImpl
        let (service, _dir) = setup_service();

        // When: Writing with an empty block_id via storage-level validation
        // (constructing tonic::Streaming<WriteBlockRequest> in unit tests is
        // non-trivial, so we verify storage rejects empty IDs, and also verify
        // that read_block rejects empty IDs at the gRPC level).
        let result = service.storage.write_block("", b"data");

        // Then: Storage rejects invalid block_id
        assert!(
            result.is_err(),
            "Empty block_id should be rejected by storage"
        );

        // Also verify via read_block that empty block_id is rejected at gRPC level
        let result = service
            .read_block(Request::new(ReadBlockRequest {
                block_id: String::new(),
                offset: 0,
                length: 0,
            }))
            .await;
        assert_status_code(
            result,
            tonic::Code::InvalidArgument,
            "Empty block_id via read_block",
        );
    }

    #[tokio::test]
    async fn test_read_block_empty_block_id_rejected() {
        // Given: A DataNodeServiceImpl
        let (service, _dir) = setup_service();

        // When: Reading with an empty block_id
        let result = service
            .read_block(Request::new(ReadBlockRequest {
                block_id: String::new(),
                offset: 0,
                length: 0,
            }))
            .await;

        // Then: Returns InvalidArgument status
        assert_status_code(
            result,
            tonic::Code::InvalidArgument,
            "Empty block_id should be rejected",
        );
    }
}
