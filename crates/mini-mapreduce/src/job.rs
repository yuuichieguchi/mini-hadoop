use mini_common::types::KeyValue;

pub trait Mapper: Send + Sync + 'static {
    fn map(&self, key: &[u8], value: &[u8]) -> Vec<KeyValue>;
}

pub trait Reducer: Send + Sync + 'static {
    fn reduce(&self, key: &[u8], values: Vec<&[u8]>) -> Vec<Vec<u8>>;
}
