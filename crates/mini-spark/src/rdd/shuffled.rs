use std::sync::Arc;

use mini_common::error::{MiniHadoopError, Result};

use super::{next_rdd_id, Dependency, DynData, Partition, PartitionerFn, Rdd, RddId};
use crate::executor::ShuffleManager;

pub struct ShuffledRdd {
    id: RddId,
    parent: Arc<dyn Rdd>,
    shuffle_id: usize,
    num_output_partitions: usize,
    aggregator: Option<Arc<dyn Fn(DynData, DynData) -> DynData + Send + Sync>>,
    shuffle_manager: Arc<ShuffleManager>,
    partitioner_fn: Option<PartitionerFn>,
}

impl ShuffledRdd {
    pub fn new(
        parent: Arc<dyn Rdd>,
        shuffle_id: usize,
        num_output_partitions: usize,
        aggregator: Option<Arc<dyn Fn(DynData, DynData) -> DynData + Send + Sync>>,
        shuffle_manager: Arc<ShuffleManager>,
    ) -> Self {
        Self {
            id: next_rdd_id(),
            parent,
            shuffle_id,
            num_output_partitions,
            aggregator,
            shuffle_manager,
            partitioner_fn: None,
        }
    }

    pub fn with_partitioner(mut self, p: PartitionerFn) -> Self {
        self.partitioner_fn = Some(p);
        self
    }
}

impl Rdd for ShuffledRdd {
    fn id(&self) -> RddId {
        self.id
    }

    fn partitions(&self) -> Vec<Partition> {
        (0..self.num_output_partitions)
            .map(|i| Partition {
                index: i,
                rdd_id: self.id,
            })
            .collect()
    }

    fn compute(&self, partition: &Partition) -> Result<Vec<DynData>> {
        let data = match self.shuffle_manager.read(self.shuffle_id, partition.index) {
            Ok(d) => d,
            Err(MiniHadoopError::NotFound(_)) => return Ok(vec![]),
            Err(e) => return Err(e),
        };

        if let Some(ref aggregator) = self.aggregator {
            use std::collections::HashMap;
            let mut groups: Vec<(String, DynData)> = Vec::new();
            let mut key_indices: HashMap<String, usize> = HashMap::new();

            for item in &data {
                if let Some(pair) = item.downcast_ref::<(DynData, DynData)>() {
                    if let Some(key_str) = pair.0.downcast_ref::<String>() {
                        let key = key_str.clone();
                        if let Some(&idx) = key_indices.get(&key) {
                            let (_, ref mut acc) = groups[idx];
                            *acc = (aggregator)(acc.clone(), pair.1.clone());
                        } else {
                            let idx = groups.len();
                            key_indices.insert(key.clone(), idx);
                            groups.push((key, pair.1.clone()));
                        }
                    }
                }
            }

            Ok(groups
                .into_iter()
                .map(|(key, value)| {
                    Arc::new((Arc::new(key) as DynData, value)) as DynData
                })
                .collect())
        } else {
            Ok(data)
        }
    }

    fn dependencies(&self) -> Vec<Dependency> {
        vec![Dependency::Shuffle {
            parent_rdd_id: self.parent.id(),
            shuffle_id: self.shuffle_id,
            num_output_partitions: self.num_output_partitions,
        }]
    }

    fn num_partitions(&self) -> usize {
        self.num_output_partitions
    }

    fn partitioner(&self) -> Option<PartitionerFn> {
        self.partitioner_fn.clone()
    }
}
