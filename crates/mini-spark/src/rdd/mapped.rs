use std::sync::Arc;

use mini_common::error::Result;

use super::{next_rdd_id, Dependency, DynData, Partition, Rdd, RddId};

pub struct MappedRdd {
    id: RddId,
    parent: Arc<dyn Rdd>,
    func: Arc<dyn Fn(DynData) -> DynData + Send + Sync>,
}

impl MappedRdd {
    pub fn new(
        parent: Arc<dyn Rdd>,
        func: Arc<dyn Fn(DynData) -> DynData + Send + Sync>,
    ) -> Self {
        Self {
            id: next_rdd_id(),
            parent,
            func,
        }
    }
}

impl Rdd for MappedRdd {
    fn id(&self) -> RddId {
        self.id
    }

    fn partitions(&self) -> Vec<Partition> {
        (0..self.parent.num_partitions())
            .map(|i| Partition {
                index: i,
                rdd_id: self.id,
            })
            .collect()
    }

    fn compute(&self, partition: &Partition) -> Result<Vec<DynData>> {
        let parent_partition = Partition {
            index: partition.index,
            rdd_id: self.parent.id(),
        };
        let parent_data = self.parent.compute(&parent_partition)?;
        Ok(parent_data.into_iter().map(|d| (self.func)(d)).collect())
    }

    fn dependencies(&self) -> Vec<Dependency> {
        vec![Dependency::Narrow {
            parent_rdd_id: self.parent.id(),
        }]
    }

    fn num_partitions(&self) -> usize {
        self.parent.num_partitions()
    }
}
