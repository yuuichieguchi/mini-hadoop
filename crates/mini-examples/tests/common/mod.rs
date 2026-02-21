use std::io::Write;
use std::path::PathBuf;

use tempfile::TempDir;

/// Create a temporary input file with the given content and return its path.
pub fn write_input_file(dir: &TempDir, name: &str, content: &str) -> PathBuf {
    let path = dir.path().join(name);
    let mut file = std::fs::File::create(&path).expect("failed to create input file");
    file.write_all(content.as_bytes())
        .expect("failed to write input file");
    path
}
