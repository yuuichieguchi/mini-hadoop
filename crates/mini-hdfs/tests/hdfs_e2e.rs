//! End-to-end integration tests for mini-HDFS.
//!
//! Each test spins up a real NameNode + DataNode gRPC cluster on random ports,
//! exercises the HdfsClient against real TCP connections, and verifies full
//! put / get / ls / rm round-trips.
//!
//! Coverage:
//! - Small file put/get round-trip
//! - Exact chunk boundary (64 KB) round-trip
//! - Directory listing after multiple puts
//! - File deletion and verification
//! - Multiple files with different content
//! - Non-existent file error handling
//! - Large file (> 64 KB) round-trip
//! - Multi-DataNode cluster put/get

use std::sync::Arc;

use mini_hdfs::datanode::service::DataNodeServiceImpl;
use mini_hdfs::datanode::storage::BlockStorage;
use mini_hdfs::namenode::service::NameNodeServiceImpl;
use mini_hdfs::namenode::state::NameNodeState;
use mini_hdfs::proto::data_node_service_server::DataNodeServiceServer;
use mini_hdfs::proto::name_node_service_server::NameNodeServiceServer;
use mini_hdfs::proto::{name_node_service_client::NameNodeServiceClient, DataNodeHeartbeatRequest};
use mini_hdfs::HdfsClient;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;

// ==================== Test Helpers ====================

// NOTE: This helper mirrors the setup in src/client.rs tests.
// Duplication is necessary because integration tests cannot access
// #[cfg(test)] modules from the crate under test.
/// Spin up an in-process NameNode + single DataNode gRPC cluster.
///
/// 1. Binds NameNode server to `127.0.0.1:0` (OS-assigned random port).
/// 2. Binds DataNode server to `127.0.0.1:0`.
/// 3. Starts both servers as background tasks.
/// 4. Registers the DataNode with the NameNode via a heartbeat RPC.
///
/// Returns `(namenode_addr, datanode_addr, temp_dir)`.
/// The `temp_dir` must be kept alive for the duration of the test so block
/// storage is not cleaned up prematurely.
async fn setup_cluster() -> (String, String, TempDir) {
    // --- NameNode ---
    let nn_state = Arc::new(NameNodeState::new());
    let nn_service = NameNodeServiceImpl::new(Arc::clone(&nn_state));

    let nn_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("failed to bind NameNode listener");
    let nn_addr = nn_listener.local_addr().unwrap();
    let nn_addr_str = format!("http://127.0.0.1:{}", nn_addr.port());

    let nn_incoming = TcpListenerStream::new(nn_listener);
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(NameNodeServiceServer::new(nn_service))
            .serve_with_incoming(nn_incoming)
            .await
            .expect("NameNode server failed");
    });

    // --- DataNode ---
    let temp_dir = TempDir::new().expect("failed to create temp dir");
    let storage = Arc::new(
        BlockStorage::new(temp_dir.path().to_path_buf()).expect("failed to create BlockStorage"),
    );
    let dn_service = DataNodeServiceImpl::new(storage);

    let dn_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("failed to bind DataNode listener");
    let dn_addr = dn_listener.local_addr().unwrap();
    let dn_addr_str = format!("http://127.0.0.1:{}", dn_addr.port());

    let dn_incoming = TcpListenerStream::new(dn_listener);
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(DataNodeServiceServer::new(dn_service))
            .serve_with_incoming(dn_incoming)
            .await
            .expect("DataNode server failed");
    });

    // Wait for servers to be ready (retry-based, not fixed sleep)
    for _ in 0..20 {
        if mini_hdfs::proto::name_node_service_client::NameNodeServiceClient::connect(
            nn_addr_str.clone(),
        )
        .await
        .is_ok()
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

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

// NOTE: This helper mirrors the setup in src/client.rs tests.
// Duplication is necessary because integration tests cannot access
// #[cfg(test)] modules from the crate under test.
/// Spin up an in-process NameNode + N DataNode gRPC cluster.
///
/// Each DataNode gets its own temp sub-directory, random port, and unique ID.
/// Returns `(namenode_addr, Vec<datanode_addrs>, temp_dir)`.
/// The single `temp_dir` contains sub-directories for each DataNode.
async fn setup_multi_dn_cluster(num_datanodes: usize) -> (String, Vec<String>, TempDir) {
    // --- NameNode ---
    let nn_state = Arc::new(NameNodeState::new());
    let nn_service = NameNodeServiceImpl::new(Arc::clone(&nn_state));

    let nn_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("failed to bind NameNode listener");
    let nn_addr = nn_listener.local_addr().unwrap();
    let nn_addr_str = format!("http://127.0.0.1:{}", nn_addr.port());

    let nn_incoming = TcpListenerStream::new(nn_listener);
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(NameNodeServiceServer::new(nn_service))
            .serve_with_incoming(nn_incoming)
            .await
            .expect("NameNode server failed");
    });

    // --- DataNodes ---
    let temp_dir = TempDir::new().expect("failed to create temp dir");
    let mut dn_addrs = Vec::with_capacity(num_datanodes);

    for i in 0..num_datanodes {
        let dn_data_dir = temp_dir.path().join(format!("dn-{i}"));
        std::fs::create_dir_all(&dn_data_dir).expect("failed to create DN data dir");

        let storage = Arc::new(
            BlockStorage::new(dn_data_dir).expect("failed to create BlockStorage"),
        );
        let dn_service = DataNodeServiceImpl::new(storage);

        let dn_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("failed to bind DataNode listener");
        let dn_addr = dn_listener.local_addr().unwrap();
        let dn_addr_str = format!("http://127.0.0.1:{}", dn_addr.port());
        dn_addrs.push(dn_addr_str.clone());

        let dn_incoming = TcpListenerStream::new(dn_listener);
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(DataNodeServiceServer::new(dn_service))
                .serve_with_incoming(dn_incoming)
                .await
                .expect("DataNode server failed");
        });
    }

    // Wait for servers to be ready (retry-based, not fixed sleep)
    for _ in 0..20 {
        if mini_hdfs::proto::name_node_service_client::NameNodeServiceClient::connect(
            nn_addr_str.clone(),
        )
        .await
        .is_ok()
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    // --- Register all DataNodes with NameNode via heartbeat ---
    let mut nn_client = NameNodeServiceClient::connect(nn_addr_str.clone())
        .await
        .expect("failed to connect to NameNode for heartbeat registration");

    for (i, addr) in dn_addrs.iter().enumerate() {
        nn_client
            .data_node_heartbeat(tonic::Request::new(DataNodeHeartbeatRequest {
                datanode_id: format!("dn-multi-{i}"),
                address: addr.clone(),
                available_space: 10_000_000_000, // 10 GB
            }))
            .await
            .expect("heartbeat registration should succeed");
    }

    (nn_addr_str, dn_addrs, temp_dir)
}

// ==================== Happy Path ====================

#[tokio::test]
async fn test_e2e_put_get_small_file() {
    // Given: A running cluster and a small local file (< 64 KB)
    let (nn_addr, _dn_addr, _temp_dir) = setup_cluster().await;
    let client = HdfsClient::connect(&nn_addr)
        .await
        .expect("should connect to NameNode");

    let local_dir = TempDir::new().unwrap();
    let src_path = local_dir.path().join("small.txt");
    let dst_path = local_dir.path().join("small_out.txt");
    let content = b"Hello, mini-HDFS! This is a small file for E2E testing.";
    std::fs::write(&src_path, content).expect("failed to write local source file");

    // When: Putting the file to HDFS and getting it back
    client
        .put(&src_path, "/e2e/small.txt")
        .await
        .expect("put should succeed");

    client
        .get("/e2e/small.txt", &dst_path)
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
async fn test_e2e_put_get_exact_chunk_boundary() {
    // This tests the 64 KB *streaming* chunk boundary (the gRPC stream chunk size),
    // not the 64 MB HDFS block size boundary.

    // Given: A running cluster and a file exactly 64 KB in size
    let (nn_addr, _dn_addr, _temp_dir) = setup_cluster().await;
    let client = HdfsClient::connect(&nn_addr)
        .await
        .expect("should connect to NameNode");

    let local_dir = TempDir::new().unwrap();
    let src_path = local_dir.path().join("exact_64k.bin");
    let dst_path = local_dir.path().join("exact_64k_out.bin");

    // Create exactly 64 KB of deterministic data
    let content: Vec<u8> = (0..64 * 1024).map(|i| (i % 256) as u8).collect();
    std::fs::write(&src_path, &content).expect("failed to write local source file");

    // When: Putting the file to HDFS and getting it back
    client
        .put(&src_path, "/e2e/exact_64k.bin")
        .await
        .expect("put should succeed");

    client
        .get("/e2e/exact_64k.bin", &dst_path)
        .await
        .expect("get should succeed");

    // Then: The downloaded content matches the original exactly
    let downloaded = std::fs::read(&dst_path).expect("failed to read downloaded file");
    assert_eq!(
        downloaded.len(),
        64 * 1024,
        "Downloaded file should be exactly 64 KB"
    );
    assert_eq!(
        downloaded, content,
        "Downloaded file content should match the original byte-for-byte"
    );
}

#[tokio::test]
async fn test_e2e_put_ls() {
    // Given: A running cluster
    let (nn_addr, _dn_addr, _temp_dir) = setup_cluster().await;
    let client = HdfsClient::connect(&nn_addr)
        .await
        .expect("should connect to NameNode");

    let local_dir = TempDir::new().unwrap();
    let file_a = local_dir.path().join("alpha.txt");
    let file_b = local_dir.path().join("beta.txt");
    std::fs::write(&file_a, b"alpha content").unwrap();
    std::fs::write(&file_b, b"beta content").unwrap();

    // When: Putting 2 files and listing the directory
    client
        .put(&file_a, "/listing/alpha.txt")
        .await
        .expect("put alpha.txt should succeed");
    client
        .put(&file_b, "/listing/beta.txt")
        .await
        .expect("put beta.txt should succeed");

    let entries = client
        .ls("/listing/")
        .await
        .expect("ls should succeed");

    // Then: Both files appear in the listing
    assert_eq!(
        entries.len(),
        2,
        "ls /listing/ should return 2 entries, got {}",
        entries.len()
    );

    let names: Vec<&str> = entries.iter().map(|e| e.name.as_str()).collect();
    assert!(
        names.iter().any(|n| n.contains("alpha.txt")),
        "Should contain alpha.txt in listing, got: {:?}",
        names
    );
    assert!(
        names.iter().any(|n| n.contains("beta.txt")),
        "Should contain beta.txt in listing, got: {:?}",
        names
    );
}

#[tokio::test]
async fn test_e2e_put_rm() {
    // Given: A running cluster with a file uploaded
    let (nn_addr, _dn_addr, _temp_dir) = setup_cluster().await;
    let client = HdfsClient::connect(&nn_addr)
        .await
        .expect("should connect to NameNode");

    let local_dir = TempDir::new().unwrap();
    let src_path = local_dir.path().join("removable.txt");
    std::fs::write(&src_path, b"this file will be removed").unwrap();

    client
        .put(&src_path, "/remove/removable.txt")
        .await
        .expect("put should succeed");

    // Verify file exists via ls
    let before = client
        .ls("/remove/")
        .await
        .expect("ls before rm should succeed");
    assert_eq!(
        before.len(),
        1,
        "Directory should contain 1 file before rm"
    );

    // When: Removing the file
    let removed = client
        .rm("/remove/removable.txt")
        .await
        .expect("rm should succeed");

    // Then: rm returns true and file is gone
    assert!(removed, "rm should return true for an existing file");

    let after = client
        .ls("/remove/")
        .await
        .expect("ls after rm should succeed");
    assert!(
        after.is_empty(),
        "Directory should be empty after rm, got {} entries",
        after.len()
    );
}

#[tokio::test]
async fn test_e2e_put_get_multiple_files() {
    // Given: A running cluster
    let (nn_addr, _dn_addr, _temp_dir) = setup_cluster().await;
    let client = HdfsClient::connect(&nn_addr)
        .await
        .expect("should connect to NameNode");

    let local_dir = TempDir::new().unwrap();

    // Create 3 files with distinct content
    let files = vec![
        ("file1.txt", b"Content of file number one." as &[u8]),
        ("file2.txt", b"Completely different content for file two." as &[u8]),
        ("file3.txt", b"Third file with yet another payload." as &[u8]),
    ];

    // When: Putting all 3 files to HDFS
    for (name, content) in &files {
        let src = local_dir.path().join(name);
        std::fs::write(&src, content).unwrap();
        client
            .put(&src, &format!("/multi/{name}"))
            .await
            .unwrap_or_else(|e| panic!("put {name} should succeed: {e}"));
    }

    // Then: Getting each file back yields the correct content
    for (name, expected_content) in &files {
        let dst = local_dir.path().join(format!("{name}.out"));
        client
            .get(&format!("/multi/{name}"), &dst)
            .await
            .unwrap_or_else(|e| panic!("get {name} should succeed: {e}"));

        let downloaded = std::fs::read(&dst)
            .unwrap_or_else(|e| panic!("failed to read downloaded {name}: {e}"));
        assert_eq!(
            downloaded.as_slice(),
            *expected_content,
            "Content mismatch for {name}"
        );
    }
}

// ==================== Error Handling ====================

#[tokio::test]
async fn test_e2e_get_nonexistent() {
    // Given: A running cluster with no files uploaded
    let (nn_addr, _dn_addr, _temp_dir) = setup_cluster().await;
    let client = HdfsClient::connect(&nn_addr)
        .await
        .expect("should connect to NameNode");

    let local_dir = TempDir::new().unwrap();
    let dst_path = local_dir.path().join("should_not_exist.txt");

    // When: Attempting to get a file that does not exist
    let result = client.get("/nonexistent/ghost.txt", &dst_path).await;

    // Then: Should return a "not found" error
    let err = result.unwrap_err();
    let err_msg = err.to_string().to_lowercase();
    assert!(
        err_msg.contains("not found") || err_msg.contains("notfound"),
        "Expected 'not found' error, got: {err}"
    );

    // And the local file should NOT have been created
    assert!(
        !dst_path.exists(),
        "Local destination file should not exist after a failed get"
    );
}

// ==================== Large File ====================

#[tokio::test]
async fn test_e2e_put_get_large_file() {
    // Given: A running cluster and a file larger than 64 KB (200 KB)
    let (nn_addr, _dn_addr, _temp_dir) = setup_cluster().await;
    let client = HdfsClient::connect(&nn_addr)
        .await
        .expect("should connect to NameNode");

    let local_dir = TempDir::new().unwrap();
    let src_path = local_dir.path().join("large.bin");
    let dst_path = local_dir.path().join("large_out.bin");

    // Create 200 KB of deterministic data
    let size = 200 * 1024;
    let content: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
    std::fs::write(&src_path, &content).expect("failed to write large local file");

    // When: Putting the large file to HDFS and getting it back
    client
        .put(&src_path, "/e2e/large.bin")
        .await
        .expect("put large file should succeed");

    client
        .get("/e2e/large.bin", &dst_path)
        .await
        .expect("get large file should succeed");

    // Then: The downloaded content matches the original
    let downloaded = std::fs::read(&dst_path).expect("failed to read downloaded large file");
    assert_eq!(
        downloaded.len(),
        size,
        "Downloaded file should be {} bytes, got {}",
        size,
        downloaded.len()
    );
    assert_eq!(
        downloaded, content,
        "Downloaded large file content should match the original byte-for-byte"
    );
}

// ==================== Multi-DataNode ====================

#[tokio::test]
async fn test_e2e_multiple_datanodes() {
    // NOTE: This test verifies correctness of put/get/ls on a multi-DataNode cluster.
    // It does not verify that data is physically distributed across DataNodes,
    // which would require inspecting the TempDir subdirectories for block files.

    // Given: A cluster with 3 DataNodes
    let (nn_addr, dn_addrs, _temp_dir) = setup_multi_dn_cluster(3).await;
    assert_eq!(dn_addrs.len(), 3, "Should have 3 DataNode addresses");

    let client = HdfsClient::connect(&nn_addr)
        .await
        .expect("should connect to NameNode");

    let local_dir = TempDir::new().unwrap();

    // When: Putting and getting multiple files through a multi-DN cluster
    let files = vec![
        ("multi_dn_1.txt", b"Data for multi-DN test file 1" as &[u8]),
        ("multi_dn_2.txt", b"Data for multi-DN test file 2" as &[u8]),
    ];

    for (name, content) in &files {
        let src = local_dir.path().join(name);
        std::fs::write(&src, content).unwrap();
        client
            .put(&src, &format!("/multi_dn/{name}"))
            .await
            .unwrap_or_else(|e| panic!("put {name} should succeed: {e}"));
    }

    // Then: Each file can be retrieved with correct content
    for (name, expected_content) in &files {
        let dst = local_dir.path().join(format!("{name}.out"));
        client
            .get(&format!("/multi_dn/{name}"), &dst)
            .await
            .unwrap_or_else(|e| panic!("get {name} should succeed: {e}"));

        let downloaded = std::fs::read(&dst)
            .unwrap_or_else(|e| panic!("failed to read downloaded {name}: {e}"));
        assert_eq!(
            downloaded.as_slice(),
            *expected_content,
            "Content mismatch for {name} in multi-DN cluster"
        );
    }

    // Also verify ls works across the multi-DN cluster
    let entries = client
        .ls("/multi_dn/")
        .await
        .expect("ls should succeed on multi-DN cluster");
    assert_eq!(
        entries.len(),
        2,
        "ls /multi_dn/ should return 2 entries, got {}",
        entries.len()
    );
}