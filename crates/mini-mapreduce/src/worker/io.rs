use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Seek, SeekFrom, Write};
use std::path::Path;

use mini_common::error::{MiniHadoopError, Result};
use mini_common::types::KeyValue;

pub fn read_input_split(file: &Path, offset: u64, length: u64) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut f = File::open(file)?;
    if offset > 0 {
        f.seek(SeekFrom::Start(offset))?;
    }
    let mut reader = BufReader::new(f);
    if offset > 0 {
        // Skip partial first line — when offset lands mid-line, discard remainder of that line
        let mut discard = String::new();
        reader.read_line(&mut discard)?;
    }
    let mut results = Vec::new();
    let mut bytes_read: u64 = 0;

    for (line_num, line_result) in (0_u64..).zip(reader.lines()) {
        let line = line_result?;
        let line_bytes = line.len() as u64 + 1; // +1 for newline
        results.push((line_num.to_string().into_bytes(), line.into_bytes()));
        bytes_read += line_bytes;

        if length > 0 && bytes_read >= length {
            break;
        }
    }

    Ok(results)
}

pub fn write_intermediate(path: &Path, data: &[KeyValue]) -> Result<()> {
    let bytes =
        bincode::serialize(data).map_err(|e| MiniHadoopError::Serialization(e.to_string()))?;
    std::fs::write(path, bytes)?;
    Ok(())
}

pub fn read_intermediate(path: &Path) -> Result<Vec<KeyValue>> {
    let bytes = std::fs::read(path)?;
    bincode::deserialize(&bytes).map_err(|e| MiniHadoopError::Serialization(e.to_string()))
}

pub fn write_output(path: &Path, data: &[(Vec<u8>, Vec<u8>)]) -> Result<()> {
    let file = File::create(path)?;
    let mut writer = BufWriter::new(file);
    for (key, value) in data {
        writeln!(
            writer,
            "{}\t{}",
            String::from_utf8_lossy(key),
            String::from_utf8_lossy(value)
        )?;
    }
    Ok(())
}

pub fn read_output(path: &Path) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let file = File::open(path)?;
    let reader = BufReader::new(file);
    let mut results = Vec::new();

    for line_result in reader.lines() {
        let line = line_result?;
        if line.is_empty() {
            continue;
        }
        let mut parts = line.splitn(2, '\t');
        let key = parts.next().unwrap_or("").as_bytes().to_vec();
        let value = parts.next().unwrap_or("").as_bytes().to_vec();
        results.push((key, value));
    }

    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::TempDir;

    #[test]
    fn test_read_input_split_full_file() {
        let dir = TempDir::new().unwrap();
        let file = dir.path().join("input.txt");
        fs::write(&file, "line one\nline two\nline three\n").unwrap();

        let result = read_input_split(&file, 0, 0).unwrap();
        assert_eq!(result.len(), 3);
        assert_eq!(result[0].0, b"0");
        assert_eq!(result[0].1, b"line one");
        assert_eq!(result[1].0, b"1");
        assert_eq!(result[1].1, b"line two");
        assert_eq!(result[2].0, b"2");
        assert_eq!(result[2].1, b"line three");
    }

    #[test]
    fn test_read_input_split_with_offset() {
        let dir = TempDir::new().unwrap();
        let file = dir.path().join("input.txt");
        // "line one\n" = 9 bytes, "line two\n" = 9 bytes
        fs::write(&file, "line one\nline two\nline three\n").unwrap();

        // Read starting at offset 9 — this skips "line two" (the line at that position)
        // and reads "line three" as the first result
        let result = read_input_split(&file, 9, 20).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].1, b"line three");
    }

    #[test]
    fn test_write_and_read_intermediate() {
        let dir = TempDir::new().unwrap();
        let file = dir.path().join("intermediate.bin");

        let data = vec![
            KeyValue::from_str("hello", "1"),
            KeyValue::from_str("world", "1"),
            KeyValue::from_str("hello", "1"),
        ];

        write_intermediate(&file, &data).unwrap();
        let result = read_intermediate(&file).unwrap();
        assert_eq!(result, data);
    }

    #[test]
    fn test_intermediate_empty() {
        let dir = TempDir::new().unwrap();
        let file = dir.path().join("empty.bin");

        write_intermediate(&file, &[]).unwrap();
        let result = read_intermediate(&file).unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn test_write_and_read_output() {
        let dir = TempDir::new().unwrap();
        let file = dir.path().join("output.txt");

        let data = vec![
            (b"hello".to_vec(), b"3".to_vec()),
            (b"world".to_vec(), b"2".to_vec()),
        ];

        write_output(&file, &data).unwrap();
        let result = read_output(&file).unwrap();
        assert_eq!(result, data);
    }

    #[test]
    fn test_read_input_split_mid_line_offset_skips_partial() {
        let dir = TempDir::new().unwrap();
        let file = dir.path().join("input.txt");
        // "line one\n" = 9 bytes, "line two\n" = 9 bytes, "line three\n" = 11 bytes
        fs::write(&file, "line one\nline two\nline three\n").unwrap();

        // offset=5 is in the middle of "line one" (at "one\n...")
        // Should skip the partial "one" and start from "line two"
        let result = read_input_split(&file, 5, 0).unwrap();
        assert!(!result.is_empty());
        assert_eq!(
            result[0].1, b"line two",
            "Should skip partial first line and start from 'line two'"
        );
    }

    #[test]
    fn test_read_input_split_exact_line_boundary_offset() {
        let dir = TempDir::new().unwrap();
        let file = dir.path().join("input.txt");
        fs::write(&file, "line one\nline two\nline three\n").unwrap();

        // offset=9 is at start of "line two" — skips "line two" (discarded as partial), reads "line three"
        let result = read_input_split(&file, 9, 20).unwrap();
        assert!(!result.is_empty());
        assert_eq!(result[0].1, b"line three");
    }

    #[test]
    fn test_output_with_special_characters() {
        let dir = TempDir::new().unwrap();
        let file = dir.path().join("output.txt");

        let data = vec![(b"hello world".to_vec(), b"1".to_vec())];

        write_output(&file, &data).unwrap();

        let content = fs::read_to_string(&file).unwrap();
        assert_eq!(content, "hello world\t1\n");

        let result = read_output(&file).unwrap();
        assert_eq!(result, data);
    }
}
