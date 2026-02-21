use dashmap::DashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use mini_common::error::{MiniHadoopError, Result};

use crate::rdd::{DynData, Partition, PartitionerFn, Rdd};

pub struct ShuffleManager {
    data: DashMap<(usize, usize), Vec<DynData>>,
    next_id: AtomicUsize,
}

impl Default for ShuffleManager {
    fn default() -> Self {
        Self::new()
    }
}

impl ShuffleManager {
    pub fn new() -> Self {
        Self {
            data: DashMap::new(),
            next_id: AtomicUsize::new(0),
        }
    }

    pub fn next_shuffle_id(&self) -> usize {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    pub fn write(&self, shuffle_id: usize, reduce_partition: usize, data: Vec<DynData>) {
        self.data
            .entry((shuffle_id, reduce_partition))
            .or_default()
            .extend(data);
    }

    pub fn read(&self, shuffle_id: usize, reduce_partition: usize) -> Result<Vec<DynData>> {
        self.data
            .get(&(shuffle_id, reduce_partition))
            .map(|entry| entry.value().clone())
            .ok_or_else(|| {
                MiniHadoopError::NotFound(format!(
                    "shuffle data not found for shuffle_id={}, partition={}",
                    shuffle_id, reduce_partition
                ))
            })
    }
}

// ==================== SparkTask ====================

pub enum SparkTask {
    ShuffleMapTask {
        stage_id: usize,
        partition: Partition,
        rdd: Arc<dyn Rdd>,
        shuffle_id: usize,
        num_output_partitions: usize,
        partitioner: Option<PartitionerFn>,
    },
    ResultTask {
        stage_id: usize,
        partition: Partition,
        rdd: Arc<dyn Rdd>,
    },
}

pub enum TaskResult {
    ShuffleMapResult,
    ResultTaskOutput(Vec<DynData>),
}

// ==================== LocalExecutor ====================

pub struct LocalExecutor {
    shuffle_manager: Arc<ShuffleManager>,
}

impl LocalExecutor {
    pub fn new(shuffle_manager: Arc<ShuffleManager>) -> Self {
        Self { shuffle_manager }
    }

    pub fn execute_task(&self, task: SparkTask) -> Result<TaskResult> {
        match task {
            SparkTask::ResultTask { partition, rdd, .. } => {
                let data = rdd.compute(&partition)?;
                Ok(TaskResult::ResultTaskOutput(data))
            }
            SparkTask::ShuffleMapTask {
                partition,
                rdd,
                shuffle_id,
                num_output_partitions,
                partitioner,
                ..
            } => {
                let data = rdd.compute(&partition)?;
                let mut buckets: Vec<Vec<DynData>> =
                    (0..num_output_partitions).map(|_| Vec::new()).collect();
                for (i, element) in data.into_iter().enumerate() {
                    let target_partition = if let Some(ref p) = partitioner {
                        p(&element)
                    } else {
                        i % num_output_partitions
                    };
                    buckets[target_partition].push(element);
                }
                for (reduce_partition, bucket) in buckets.into_iter().enumerate() {
                    if !bucket.is_empty() {
                        self.shuffle_manager
                            .write(shuffle_id, reduce_partition, bucket);
                    }
                }
                Ok(TaskResult::ShuffleMapResult)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn to_dyn(val: i32) -> DynData {
        Arc::new(val) as DynData
    }

    fn from_dyn(data: &DynData) -> i32 {
        *data.downcast_ref::<i32>().unwrap()
    }

    // ==================== ShuffleManager Tests ====================

    #[test]
    fn test_shuffle_manager_write_read() {
        // Given: a ShuffleManager with data written to (shuffle_id=0, partition=0)
        let manager = ShuffleManager::new();
        let data = vec![to_dyn(10), to_dyn(20), to_dyn(30)];

        // When: writing data and then reading it back
        manager.write(0, 0, data);
        let result = manager.read(0, 0).unwrap();

        // Then: should return the same values
        let values: Vec<i32> = result.iter().map(|d| from_dyn(d)).collect();
        assert_eq!(values, vec![10, 20, 30]);
    }

    #[test]
    fn test_shuffle_manager_append() {
        // Given: a ShuffleManager with initial data at (shuffle_id=1, partition=2)
        let manager = ShuffleManager::new();
        let data1 = vec![to_dyn(1), to_dyn(2)];
        let data2 = vec![to_dyn(3), to_dyn(4)];

        // When: writing twice to the same key
        manager.write(1, 2, data1);
        manager.write(1, 2, data2);
        let result = manager.read(1, 2).unwrap();

        // Then: data should be appended, not replaced
        let values: Vec<i32> = result.iter().map(|d| from_dyn(d)).collect();
        assert_eq!(values, vec![1, 2, 3, 4]);
    }

    #[test]
    fn test_shuffle_manager_read_missing_error() {
        // Given: a ShuffleManager with no data written
        let manager = ShuffleManager::new();

        // When: reading a non-existent key
        let result = manager.read(99, 99);

        // Then: should return a NotFound error
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(
            matches!(err, MiniHadoopError::NotFound(_)),
            "Expected NotFound error, got: {:?}",
            err
        );
    }

    #[test]
    fn test_shuffle_manager_id_uniqueness() {
        // Given: a ShuffleManager
        let manager = ShuffleManager::new();

        // When: generating 3 shuffle IDs
        let id1 = manager.next_shuffle_id();
        let id2 = manager.next_shuffle_id();
        let id3 = manager.next_shuffle_id();

        // Then: all IDs should be different
        assert_ne!(id1, id2);
        assert_ne!(id2, id3);
        assert_ne!(id1, id3);
    }

    // ==================== LocalExecutor Tests ====================

    use crate::rdd::{ParallelCollectionRdd, Partition};

    #[test]
    fn test_executor_result_task() {
        // Given: a ParallelCollectionRdd with [1, 2, 3] in one partition
        let sm = Arc::new(ShuffleManager::new());
        let executor = LocalExecutor::new(sm.clone());

        let data = vec![vec![to_dyn(1), to_dyn(2), to_dyn(3)]];
        let rdd: Arc<dyn crate::rdd::Rdd> =
            Arc::new(ParallelCollectionRdd::new(data).unwrap());
        let partition = Partition {
            index: 0,
            rdd_id: rdd.id(),
        };

        // When: executing a ResultTask on partition 0
        let task = SparkTask::ResultTask {
            stage_id: 0,
            partition,
            rdd: rdd.clone(),
        };
        let result = executor.execute_task(task).unwrap();

        // Then: should return ResultTaskOutput with [1, 2, 3]
        match result {
            TaskResult::ResultTaskOutput(output) => {
                let values: Vec<i32> = output.iter().map(|d| from_dyn(d)).collect();
                assert_eq!(values, vec![1, 2, 3]);
            }
            TaskResult::ShuffleMapResult => {
                panic!("Expected ResultTaskOutput, got ShuffleMapResult");
            }
        }
    }

    #[test]
    fn test_executor_shuffle_map_task() {
        // Given: a ParallelCollectionRdd with [10, 20, 30] in one partition
        let sm = Arc::new(ShuffleManager::new());
        let executor = LocalExecutor::new(sm.clone());

        let data = vec![vec![to_dyn(10), to_dyn(20), to_dyn(30)]];
        let rdd: Arc<dyn crate::rdd::Rdd> =
            Arc::new(ParallelCollectionRdd::new(data).unwrap());
        let partition = Partition {
            index: 0,
            rdd_id: rdd.id(),
        };

        // When: executing a ShuffleMapTask with shuffle_id=0, num_output_partitions=2
        let task = SparkTask::ShuffleMapTask {
            stage_id: 0,
            partition,
            rdd: rdd.clone(),
            shuffle_id: 0,
            num_output_partitions: 2,
            partitioner: None,
        };
        let result = executor.execute_task(task).unwrap();

        // Then: should return ShuffleMapResult
        assert!(matches!(result, TaskResult::ShuffleMapResult));

        // And: data should be distributed by index % num_output_partitions
        // Element 0 (10) -> partition 0, Element 1 (20) -> partition 1, Element 2 (30) -> partition 0
        let p0 = sm.read(0, 0).unwrap();
        assert_eq!(p0.len(), 2); // elements at index 0 and 2
        let p0_values: Vec<i32> = p0.iter().map(|d| from_dyn(d)).collect();
        assert_eq!(p0_values, vec![10, 30]);

        let p1 = sm.read(0, 1).unwrap();
        assert_eq!(p1.len(), 1); // element at index 1
        let p1_values: Vec<i32> = p1.iter().map(|d| from_dyn(d)).collect();
        assert_eq!(p1_values, vec![20]);
    }

    #[test]
    fn test_executor_shuffle_map_writes_all_partitions() {
        // Given: a ParallelCollectionRdd with [1, 2, 3, 4] in one partition
        let sm = Arc::new(ShuffleManager::new());
        let executor = LocalExecutor::new(sm.clone());

        let data = vec![vec![to_dyn(1), to_dyn(2), to_dyn(3), to_dyn(4)]];
        let rdd: Arc<dyn crate::rdd::Rdd> =
            Arc::new(ParallelCollectionRdd::new(data).unwrap());
        let partition = Partition {
            index: 0,
            rdd_id: rdd.id(),
        };

        // When: executing a ShuffleMapTask with num_output_partitions=2
        let task = SparkTask::ShuffleMapTask {
            stage_id: 0,
            partition,
            rdd: rdd.clone(),
            shuffle_id: 0,
            num_output_partitions: 2,
            partitioner: None,
        };
        let result = executor.execute_task(task).unwrap();
        assert!(matches!(result, TaskResult::ShuffleMapResult));

        // Then: both reduce partitions should have data
        // index 0 (1) -> partition 0, index 1 (2) -> partition 1,
        // index 2 (3) -> partition 0, index 3 (4) -> partition 1
        let p0 = sm.read(0, 0).unwrap();
        let p1 = sm.read(0, 1).unwrap();
        assert_eq!(p0.len(), 2);
        assert_eq!(p1.len(), 2);

        let p0_values: Vec<i32> = p0.iter().map(|d| from_dyn(d)).collect();
        assert_eq!(p0_values, vec![1, 3]);

        let p1_values: Vec<i32> = p1.iter().map(|d| from_dyn(d)).collect();
        assert_eq!(p1_values, vec![2, 4]);
    }

    #[test]
    fn test_executor_result_task_empty_partition() {
        // Given: a ParallelCollectionRdd with [[], [1]] — partition 0 is empty
        let sm = Arc::new(ShuffleManager::new());
        let executor = LocalExecutor::new(sm.clone());

        let data = vec![vec![], vec![to_dyn(1)]];
        let rdd: Arc<dyn crate::rdd::Rdd> =
            Arc::new(ParallelCollectionRdd::new(data).unwrap());
        let partition = Partition {
            index: 0,
            rdd_id: rdd.id(),
        };

        // When: executing a ResultTask on empty partition 0
        let task = SparkTask::ResultTask {
            stage_id: 0,
            partition,
            rdd: rdd.clone(),
        };
        let result = executor.execute_task(task).unwrap();

        // Then: should return an empty ResultTaskOutput
        match result {
            TaskResult::ResultTaskOutput(output) => {
                assert!(output.is_empty(), "Expected empty output for empty partition");
            }
            TaskResult::ShuffleMapResult => {
                panic!("Expected ResultTaskOutput, got ShuffleMapResult");
            }
        }
    }
}
