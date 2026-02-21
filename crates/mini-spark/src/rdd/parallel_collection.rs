use std::sync::Arc;

use mini_common::error::{MiniHadoopError, Result};

use super::{next_rdd_id, Dependency, DynData, Partition, Rdd, RddId};

pub struct ParallelCollectionRdd {
    id: RddId,
    data: Arc<Vec<Vec<DynData>>>,
}

impl ParallelCollectionRdd {
    pub fn new(data: Vec<Vec<DynData>>) -> Result<Self> {
        if data.is_empty() {
            return Err(MiniHadoopError::Partition(
                "data must not be empty".to_string(),
            ));
        }
        Ok(Self {
            id: next_rdd_id(),
            data: Arc::new(data),
        })
    }
}

impl Rdd for ParallelCollectionRdd {
    fn id(&self) -> RddId {
        self.id
    }

    fn partitions(&self) -> Vec<Partition> {
        (0..self.data.len())
            .map(|i| Partition {
                index: i,
                rdd_id: self.id,
            })
            .collect()
    }

    fn compute(&self, partition: &Partition) -> Result<Vec<DynData>> {
        self.data
            .get(partition.index)
            .cloned()
            .ok_or_else(|| {
                MiniHadoopError::Partition(format!(
                    "partition index {} out of bounds (num_partitions: {})",
                    partition.index,
                    self.data.len()
                ))
            })
    }

    fn dependencies(&self) -> Vec<Dependency> {
        vec![]
    }

    fn num_partitions(&self) -> usize {
        self.data.len()
    }
}
