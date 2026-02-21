use crate::job::{Mapper, Reducer};
use mini_common::types::KeyValue;

pub struct WordCountMapper;

impl Mapper for WordCountMapper {
    fn map(&self, _key: &[u8], value: &[u8]) -> Vec<KeyValue> {
        let text = String::from_utf8_lossy(value);
        text.split_whitespace()
            .map(|word| KeyValue::new(word.to_lowercase().into_bytes(), b"1".to_vec()))
            .collect()
    }
}

pub struct WordCountReducer;

impl Reducer for WordCountReducer {
    fn reduce(&self, _key: &[u8], values: Vec<&[u8]>) -> Vec<Vec<u8>> {
        let count = values.len();
        vec![count.to_string().into_bytes()]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mapper_empty_line() {
        let mapper = WordCountMapper;
        let result = mapper.map(b"0", b"");
        assert!(result.is_empty());
    }

    #[test]
    fn test_mapper_single_word() {
        let mapper = WordCountMapper;
        let result = mapper.map(b"0", b"hello");
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].key, b"hello");
        assert_eq!(result[0].value, b"1");
    }

    #[test]
    fn test_mapper_multiple_words() {
        let mapper = WordCountMapper;
        let result = mapper.map(b"0", b"hello world foo");
        assert_eq!(result.len(), 3);
        assert_eq!(result[0].key, b"hello");
        assert_eq!(result[1].key, b"world");
        assert_eq!(result[2].key, b"foo");
    }

    #[test]
    fn test_mapper_case_insensitive() {
        let mapper = WordCountMapper;
        let result = mapper.map(b"0", b"Hello WORLD");
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].key, b"hello");
        assert_eq!(result[1].key, b"world");
    }

    #[test]
    fn test_mapper_extra_whitespace() {
        let mapper = WordCountMapper;
        let result = mapper.map(b"0", b"  hello   world  ");
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].key, b"hello");
        assert_eq!(result[1].key, b"world");
    }

    #[test]
    fn test_reducer_single_value() {
        let reducer = WordCountReducer;
        let result = reducer.reduce(b"hello", vec![b"1"]);
        assert_eq!(result, vec![b"1".to_vec()]);
    }

    #[test]
    fn test_reducer_multiple_values() {
        let reducer = WordCountReducer;
        let result = reducer.reduce(b"hello", vec![b"1", b"1", b"1"]);
        assert_eq!(result, vec![b"3".to_vec()]);
    }
}
