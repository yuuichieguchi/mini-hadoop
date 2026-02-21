use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;

use mini_common::error::{MiniHadoopError, Result};

/// Block-level storage for DataNode.
///
/// Each block is stored as a flat file under `data_dir/<block_id>`.
pub struct BlockStorage {
    data_dir: PathBuf,
}

impl BlockStorage {
    /// Maximum allowed read length to prevent OOM (128 MB).
    const MAX_BLOCK_READ: u64 = 128 * 1024 * 1024;

    /// Create a new BlockStorage rooted at the given directory.
    /// Creates the directory (and parents) if it does not exist.
    pub fn new(data_dir: PathBuf) -> Result<Self> {
        std::fs::create_dir_all(&data_dir)?;
        Ok(Self { data_dir })
    }

    /// Validate that a block ID does not contain path traversal sequences.
    fn validate_block_id(block_id: &str) -> Result<()> {
        if block_id.is_empty()
            || block_id.contains('/')
            || block_id.contains('\\')
            || block_id.contains("..")
            || block_id.starts_with('.')
        {
            return Err(MiniHadoopError::Task(format!(
                "invalid block_id: {}",
                block_id
            )));
        }
        Ok(())
    }

    /// Return the filesystem path for a given block ID.
    fn block_path(&self, block_id: &str) -> PathBuf {
        self.data_dir.join(block_id)
    }

    /// Append `data` to the block identified by `block_id`.
    /// Creates the file if it does not yet exist.
    /// Returns the total file size after the write.
    pub fn write_block(&self, block_id: &str, data: &[u8]) -> Result<u64> {
        Self::validate_block_id(block_id)?;
        let path = self.block_path(block_id);
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)?;
        file.write_all(data)?;
        Ok(std::fs::metadata(&path)?.len())
    }

    /// Read bytes from a block starting at `offset`.
    /// If `length` is 0, read from `offset` to the end of the file.
    pub fn read_block(&self, block_id: &str, offset: u64, length: u64) -> Result<Vec<u8>> {
        Self::validate_block_id(block_id)?;
        let path = self.block_path(block_id);
        if !path.exists() {
            return Err(MiniHadoopError::NotFound(format!(
                "block not found: {}",
                block_id
            )));
        }
        let mut file = std::fs::File::open(&path)?;
        file.seek(SeekFrom::Start(offset))?;
        if length == 0 {
            let mut buf = Vec::new();
            file.read_to_end(&mut buf)?;
            Ok(buf)
        } else if length > Self::MAX_BLOCK_READ {
            Err(MiniHadoopError::Task(format!(
                "read length {} exceeds maximum {}",
                length,
                Self::MAX_BLOCK_READ
            )))
        } else {
            let mut buf = vec![0u8; length as usize];
            let n = file.read(&mut buf)?;
            buf.truncate(n);
            Ok(buf)
        }
    }

    /// Delete the block file identified by `block_id`.
    pub fn delete_block(&self, block_id: &str) -> Result<()> {
        Self::validate_block_id(block_id)?;
        let path = self.block_path(block_id);
        if !path.exists() {
            return Err(MiniHadoopError::NotFound(format!(
                "block not found: {}",
                block_id
            )));
        }
        std::fs::remove_file(&path)?;
        Ok(())
    }

    /// List all block IDs (filenames) in the data directory.
    pub fn list_blocks(&self) -> Result<Vec<String>> {
        let mut blocks = Vec::new();
        for entry in std::fs::read_dir(&self.data_dir)? {
            let entry = entry?;
            if let Some(name) = entry.file_name().to_str() {
                blocks.push(name.to_string());
            }
        }
        blocks.sort();
        Ok(blocks)
    }

    /// Check whether a block file exists.
    pub fn block_exists(&self, block_id: &str) -> Result<bool> {
        Self::validate_block_id(block_id)?;
        Ok(self.block_path(block_id).exists())
    }

    /// Return the size in bytes of a block file.
    pub fn block_size(&self, block_id: &str) -> Result<u64> {
        Self::validate_block_id(block_id)?;
        let path = self.block_path(block_id);
        if !path.exists() {
            return Err(MiniHadoopError::NotFound(format!(
                "block not found: {}",
                block_id
            )));
        }
        Ok(std::fs::metadata(&path)?.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    /// Helper: create a BlockStorage backed by a fresh temporary directory.
    fn create_test_storage() -> (BlockStorage, TempDir) {
        let dir = TempDir::new().unwrap();
        let storage = BlockStorage::new(dir.path().to_path_buf()).unwrap();
        (storage, dir)
    }

    // ==================== Happy Path ====================

    #[test]
    fn test_write_and_read_block() {
        let (storage, _dir) = create_test_storage();
        let data = b"hello, block world!";

        let size = storage.write_block("blk_001", data).unwrap();
        assert_eq!(size, data.len() as u64);

        let read_back = storage.read_block("blk_001", 0, 0).unwrap();
        assert_eq!(read_back, data);
    }

    // ==================== Error Handling ====================

    #[test]
    fn test_read_block_not_found() {
        let (storage, _dir) = create_test_storage();

        let result = storage.read_block("nonexistent_block", 0, 0);
        assert!(result.is_err());

        let err = result.unwrap_err();
        let err_msg = err.to_string();
        assert!(
            err_msg.contains("Not found") || err_msg.contains("not found"),
            "Expected NotFound error, got: {err_msg}"
        );
    }

    // ==================== Offset / Partial Reads ====================

    #[test]
    fn test_read_block_with_offset() {
        let (storage, _dir) = create_test_storage();
        let data = b"abcdefghijklmnop";

        storage.write_block("blk_offset", data).unwrap();

        // Read from offset 4 to end (length = 0 means read-to-end)
        let result = storage.read_block("blk_offset", 4, 0).unwrap();
        assert_eq!(result, b"efghijklmnop");
    }

    #[test]
    fn test_read_block_partial_length() {
        let (storage, _dir) = create_test_storage();
        let data = b"abcdefghijklmnop";

        storage.write_block("blk_partial", data).unwrap();

        // Read 5 bytes starting at offset 2
        let result = storage.read_block("blk_partial", 2, 5).unwrap();
        assert_eq!(result, b"cdefg");
    }

    #[test]
    fn test_read_block_zero_length_reads_to_end() {
        let (storage, _dir) = create_test_storage();
        let data = b"0123456789";

        storage.write_block("blk_zero_len", data).unwrap();

        // length=0 with offset=7 should read bytes 7..10 => "789"
        let result = storage.read_block("blk_zero_len", 7, 0).unwrap();
        assert_eq!(result, b"789");
    }

    // ==================== Append Behavior ====================

    #[test]
    fn test_write_block_append() {
        let (storage, _dir) = create_test_storage();

        let size1 = storage.write_block("blk_append", b"first").unwrap();
        assert_eq!(size1, 5);

        let size2 = storage.write_block("blk_append", b"second").unwrap();
        assert_eq!(size2, 11); // "first" (5) + "second" (6) = 11

        let all = storage.read_block("blk_append", 0, 0).unwrap();
        assert_eq!(all, b"firstsecond");
    }

    // ==================== Delete ====================

    #[test]
    fn test_delete_block() {
        let (storage, _dir) = create_test_storage();

        storage.write_block("blk_del", b"to be deleted").unwrap();
        assert!(storage.block_exists("blk_del").unwrap());

        storage.delete_block("blk_del").unwrap();
        assert!(!storage.block_exists("blk_del").unwrap());
    }

    #[test]
    fn test_delete_block_not_found() {
        let (storage, _dir) = create_test_storage();

        let result = storage.delete_block("ghost_block");
        assert!(result.is_err());

        let err = result.unwrap_err();
        let err_msg = err.to_string();
        assert!(
            err_msg.contains("Not found") || err_msg.contains("not found"),
            "Expected NotFound error, got: {err_msg}"
        );
    }

    // ==================== List / Exists / Size ====================

    #[test]
    fn test_list_blocks() {
        let (storage, _dir) = create_test_storage();

        storage.write_block("blk_a", b"aaa").unwrap();
        storage.write_block("blk_b", b"bbb").unwrap();
        storage.write_block("blk_c", b"ccc").unwrap();

        let mut blocks = storage.list_blocks().unwrap();
        blocks.sort();

        assert_eq!(blocks, vec!["blk_a", "blk_b", "blk_c"]);
    }

    #[test]
    fn test_block_exists_and_size() {
        let (storage, _dir) = create_test_storage();
        let data = b"size check data";

        assert!(!storage.block_exists("blk_size").unwrap());

        storage.write_block("blk_size", data).unwrap();

        assert!(storage.block_exists("blk_size").unwrap());
        assert_eq!(storage.block_size("blk_size").unwrap(), data.len() as u64);
    }
}
