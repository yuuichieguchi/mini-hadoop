pub mod filter;
pub mod flat_map;
pub mod mapped;
pub mod parallel_collection;
pub mod shuffled;

pub use filter::FilterRdd;
pub use flat_map::FlatMapRdd;
pub use mapped::MappedRdd;
pub use parallel_collection::ParallelCollectionRdd;
pub use shuffled::ShuffledRdd;

use std::any::Any;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use mini_common::error::Result;

pub type RddId = usize;
pub type PartitionIndex = usize;
pub type DynData = Arc<dyn Any + Send + Sync>;
pub type PartitionerFn = Arc<dyn Fn(&DynData) -> usize + Send + Sync>;

#[derive(Debug, Clone)]
pub struct Partition {
    pub index: PartitionIndex,
    pub rdd_id: RddId,
}

#[derive(Debug, Clone)]
pub enum Dependency {
    Narrow {
        parent_rdd_id: RddId,
    },
    Shuffle {
        parent_rdd_id: RddId,
        shuffle_id: usize,
        num_output_partitions: usize,
    },
}

pub trait Rdd: Send + Sync {
    fn id(&self) -> RddId;
    fn partitions(&self) -> Vec<Partition>;
    fn compute(&self, partition: &Partition) -> Result<Vec<DynData>>;
    fn dependencies(&self) -> Vec<Dependency>;
    fn num_partitions(&self) -> usize;
    fn partitioner(&self) -> Option<PartitionerFn> {
        None
    }
}

static NEXT_RDD_ID: AtomicUsize = AtomicUsize::new(0);

#[must_use]
pub fn next_rdd_id() -> RddId {
    NEXT_RDD_ID.fetch_add(1, Ordering::Relaxed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    // ==================== Test Helpers ====================

    fn to_dyn(val: i32) -> DynData {
        Arc::new(val) as DynData
    }

    fn from_dyn(data: &DynData) -> i32 {
        *data.downcast_ref::<i32>().unwrap()
    }

    fn to_dyn_str(val: &str) -> DynData {
        Arc::new(val.to_string()) as DynData
    }

    fn from_dyn_str(data: &DynData) -> String {
        data.downcast_ref::<String>().unwrap().clone()
    }

    // ==================== ParallelCollectionRdd ====================

    #[test]
    fn test_parallel_collection_partitions_count() {
        // Given: data split into 3 partitions
        let data = vec![
            vec![to_dyn(1), to_dyn(2)],
            vec![to_dyn(3), to_dyn(4)],
            vec![to_dyn(5), to_dyn(6)],
        ];

        // When: creating a ParallelCollectionRdd
        let rdd = ParallelCollectionRdd::new(data).unwrap();

        // Then: partitions count should be 3
        assert_eq!(rdd.partitions().len(), 3);
        assert_eq!(rdd.num_partitions(), 3);
    }

    #[test]
    fn test_parallel_collection_compute() {
        // Given: data in partition 0 is [10, 20, 30]
        let data = vec![
            vec![to_dyn(10), to_dyn(20), to_dyn(30)],
            vec![to_dyn(40)],
        ];
        let rdd = ParallelCollectionRdd::new(data).unwrap();
        let partitions = rdd.partitions();

        // When: computing partition 0
        let result = rdd.compute(&partitions[0]).unwrap();

        // Then: should return [10, 20, 30]
        let values: Vec<i32> = result.iter().map(|d| from_dyn(d)).collect();
        assert_eq!(values, vec![10, 20, 30]);
    }

    #[test]
    fn test_parallel_collection_empty_data_error() {
        // Given: empty data
        let data: Vec<Vec<DynData>> = vec![];

        // When: creating a ParallelCollectionRdd with empty data
        let result = ParallelCollectionRdd::new(data);

        // Then: should return an error
        assert!(result.is_err());
    }

    #[test]
    fn test_parallel_collection_single_partition() {
        // Given: data with a single partition
        let data = vec![vec![to_dyn(42), to_dyn(99)]];
        let rdd = ParallelCollectionRdd::new(data).unwrap();

        // When: computing the single partition
        let partitions = rdd.partitions();
        assert_eq!(partitions.len(), 1);

        let result = rdd.compute(&partitions[0]).unwrap();

        // Then: should return [42, 99]
        let values: Vec<i32> = result.iter().map(|d| from_dyn(d)).collect();
        assert_eq!(values, vec![42, 99]);
    }

    #[test]
    fn test_parallel_collection_data_distribution() {
        // Given: data distributed across 3 partitions
        let data = vec![
            vec![to_dyn(1)],
            vec![to_dyn(2), to_dyn(3)],
            vec![to_dyn(4), to_dyn(5), to_dyn(6)],
        ];
        let rdd = ParallelCollectionRdd::new(data).unwrap();
        let partitions = rdd.partitions();

        // When/Then: each partition has the correct data
        let r0: Vec<i32> = rdd.compute(&partitions[0]).unwrap().iter().map(|d| from_dyn(d)).collect();
        assert_eq!(r0, vec![1]);

        let r1: Vec<i32> = rdd.compute(&partitions[1]).unwrap().iter().map(|d| from_dyn(d)).collect();
        assert_eq!(r1, vec![2, 3]);

        let r2: Vec<i32> = rdd.compute(&partitions[2]).unwrap().iter().map(|d| from_dyn(d)).collect();
        assert_eq!(r2, vec![4, 5, 6]);
    }

    // ==================== MappedRdd ====================

    #[test]
    fn test_mapped_rdd_transform() {
        // Given: a ParallelCollectionRdd with [1, 2, 3] in one partition
        let data = vec![vec![to_dyn(1), to_dyn(2), to_dyn(3)]];
        let base: Arc<dyn Rdd> = Arc::new(ParallelCollectionRdd::new(data).unwrap());

        // When: applying map(x * 2)
        let mapped = MappedRdd::new(
            base.clone(),
            Arc::new(|d: DynData| -> DynData {
                let val = *d.downcast_ref::<i32>().unwrap();
                Arc::new(val * 2) as DynData
            }),
        );

        let partitions = mapped.partitions();
        let result = mapped.compute(&partitions[0]).unwrap();

        // Then: should return [2, 4, 6]
        let values: Vec<i32> = result.iter().map(|d| from_dyn(d)).collect();
        assert_eq!(values, vec![2, 4, 6]);
    }

    #[test]
    fn test_mapped_rdd_preserves_partitions() {
        // Given: a 3-partition ParallelCollectionRdd
        let data = vec![
            vec![to_dyn(1)],
            vec![to_dyn(2)],
            vec![to_dyn(3)],
        ];
        let base: Arc<dyn Rdd> = Arc::new(ParallelCollectionRdd::new(data).unwrap());

        // When: applying map
        let mapped = MappedRdd::new(
            base.clone(),
            Arc::new(|d: DynData| d),
        );

        // Then: num_partitions should be same as parent
        assert_eq!(mapped.num_partitions(), 3);
        assert_eq!(mapped.partitions().len(), 3);
    }

    #[test]
    fn test_mapped_rdd_narrow_dependency() {
        // Given: a MappedRdd
        let data = vec![vec![to_dyn(1)]];
        let base: Arc<dyn Rdd> = Arc::new(ParallelCollectionRdd::new(data).unwrap());
        let parent_id = base.id();

        let mapped = MappedRdd::new(
            base.clone(),
            Arc::new(|d: DynData| d),
        );

        // When: checking dependencies
        let deps = mapped.dependencies();

        // Then: should have exactly 1 Narrow dependency pointing to parent
        assert_eq!(deps.len(), 1);
        match &deps[0] {
            Dependency::Narrow { parent_rdd_id } => {
                assert_eq!(*parent_rdd_id, parent_id);
            }
            _ => panic!("Expected Narrow dependency, got Shuffle"),
        }
    }

    // ==================== FilterRdd ====================

    #[test]
    fn test_filter_rdd_filters_elements() {
        // Given: a ParallelCollectionRdd with [1, 2, 3, 4, 5, 6]
        let data = vec![vec![
            to_dyn(1),
            to_dyn(2),
            to_dyn(3),
            to_dyn(4),
            to_dyn(5),
            to_dyn(6),
        ]];
        let base: Arc<dyn Rdd> = Arc::new(ParallelCollectionRdd::new(data).unwrap());

        // When: filtering for even numbers
        let filtered = FilterRdd::new(
            base.clone(),
            Arc::new(|d: &DynData| -> bool {
                let val = *d.downcast_ref::<i32>().unwrap();
                val % 2 == 0
            }),
        );

        let partitions = filtered.partitions();
        let result = filtered.compute(&partitions[0]).unwrap();

        // Then: should return [2, 4, 6]
        let values: Vec<i32> = result.iter().map(|d| from_dyn(d)).collect();
        assert_eq!(values, vec![2, 4, 6]);
    }

    #[test]
    fn test_filter_rdd_empty_result() {
        // Given: a ParallelCollectionRdd with [1, 3, 5]
        let data = vec![vec![to_dyn(1), to_dyn(3), to_dyn(5)]];
        let base: Arc<dyn Rdd> = Arc::new(ParallelCollectionRdd::new(data).unwrap());

        // When: filtering for values > 100 (none match)
        let filtered = FilterRdd::new(
            base.clone(),
            Arc::new(|d: &DynData| -> bool {
                let val = *d.downcast_ref::<i32>().unwrap();
                val > 100
            }),
        );

        let partitions = filtered.partitions();
        let result = filtered.compute(&partitions[0]).unwrap();

        // Then: should return empty vec
        assert!(result.is_empty());
    }

    // ==================== FlatMapRdd ====================

    #[test]
    fn test_flat_map_rdd_expands_elements() {
        // Given: a ParallelCollectionRdd with ["hello", "world"]
        let data = vec![vec![to_dyn_str("hello"), to_dyn_str("world")]];
        let base: Arc<dyn Rdd> = Arc::new(ParallelCollectionRdd::new(data).unwrap());

        // When: flat_mapping each string to its characters
        let flat_mapped = FlatMapRdd::new(
            base.clone(),
            Arc::new(|d: DynData| -> Vec<DynData> {
                let s = d.downcast_ref::<String>().unwrap();
                s.chars()
                    .map(|c| Arc::new(c.to_string()) as DynData)
                    .collect()
            }),
        );

        let partitions = flat_mapped.partitions();
        let result = flat_mapped.compute(&partitions[0]).unwrap();

        // Then: "hello" (5 chars) + "world" (5 chars) = 10 elements
        assert_eq!(result.len(), 10);

        // Verify first few chars
        let chars: Vec<String> = result.iter().map(|d| from_dyn_str(d)).collect();
        assert_eq!(
            chars,
            vec!["h", "e", "l", "l", "o", "w", "o", "r", "l", "d"]
        );
    }

    #[test]
    fn test_flat_map_rdd_empty_result() {
        // Given: a ParallelCollectionRdd with [1, 2, 3]
        let data = vec![vec![to_dyn(1), to_dyn(2), to_dyn(3)]];
        let base: Arc<dyn Rdd> = Arc::new(ParallelCollectionRdd::new(data).unwrap());

        // When: flat_mapping to empty vecs for all elements
        let flat_mapped = FlatMapRdd::new(
            base.clone(),
            Arc::new(|_d: DynData| -> Vec<DynData> { vec![] }),
        );

        let partitions = flat_mapped.partitions();
        let result = flat_mapped.compute(&partitions[0]).unwrap();

        // Then: should return empty vec
        assert!(result.is_empty());
    }

    // ==================== Chain ====================

    #[test]
    fn test_chain_parallelize_map_filter() {
        // Given: data [1, 2, 3, 4, 5] in one partition
        let data = vec![vec![
            to_dyn(1),
            to_dyn(2),
            to_dyn(3),
            to_dyn(4),
            to_dyn(5),
        ]];
        let base: Arc<dyn Rdd> = Arc::new(ParallelCollectionRdd::new(data).unwrap());

        // When: map(x * 2) -> [2, 4, 6, 8, 10], then filter(> 5) -> [6, 8, 10]
        let mapped: Arc<dyn Rdd> = Arc::new(MappedRdd::new(
            base.clone(),
            Arc::new(|d: DynData| -> DynData {
                let val = *d.downcast_ref::<i32>().unwrap();
                Arc::new(val * 2) as DynData
            }),
        ));

        let filtered = FilterRdd::new(
            mapped.clone(),
            Arc::new(|d: &DynData| -> bool {
                let val = *d.downcast_ref::<i32>().unwrap();
                val > 5
            }),
        );

        let partitions = filtered.partitions();
        let result = filtered.compute(&partitions[0]).unwrap();

        // Then: should return [6, 8, 10]
        let values: Vec<i32> = result.iter().map(|d| from_dyn(d)).collect();
        assert_eq!(values, vec![6, 8, 10]);
    }

    // ==================== ID Uniqueness ====================

    #[test]
    fn test_rdd_id_uniqueness() {
        // Given: multiple RDDs created
        let data1 = vec![vec![to_dyn(1)]];
        let data2 = vec![vec![to_dyn(2)]];
        let rdd1 = ParallelCollectionRdd::new(data1).unwrap();
        let rdd2 = ParallelCollectionRdd::new(data2).unwrap();

        let base: Arc<dyn Rdd> = Arc::new(ParallelCollectionRdd::new(vec![vec![to_dyn(3)]]).unwrap());
        let mapped = MappedRdd::new(base.clone(), Arc::new(|d: DynData| d));
        let filtered = FilterRdd::new(base.clone(), Arc::new(|_: &DynData| true));
        let flat_mapped = FlatMapRdd::new(base.clone(), Arc::new(|d: DynData| vec![d]));

        // When: collecting all IDs
        let ids = vec![
            rdd1.id(),
            rdd2.id(),
            base.id(),
            mapped.id(),
            filtered.id(),
            flat_mapped.id(),
        ];

        // Then: all IDs should be distinct
        let mut unique_ids = ids.clone();
        unique_ids.sort();
        unique_ids.dedup();
        assert_eq!(
            ids.len(),
            unique_ids.len(),
            "RDD IDs should be unique, but found duplicates: {:?}",
            ids
        );
    }

    // ==================== ShuffledRdd ====================

    use crate::executor::ShuffleManager;

    #[test]
    fn test_shuffled_rdd_wide_dependency() {
        // Given: a ShuffledRdd with a parent
        let sm = Arc::new(ShuffleManager::new());
        let shuffle_id = sm.next_shuffle_id();

        let data = vec![vec![to_dyn(1), to_dyn(2)]];
        let base: Arc<dyn Rdd> = Arc::new(ParallelCollectionRdd::new(data).unwrap());
        let parent_id = base.id();

        let shuffled = ShuffledRdd::new(
            base.clone(),
            shuffle_id,
            4,
            None,
            sm.clone(),
        );

        // When: checking dependencies
        let deps = shuffled.dependencies();

        // Then: should have exactly 1 Shuffle dependency pointing to parent
        assert_eq!(deps.len(), 1);
        match &deps[0] {
            Dependency::Shuffle {
                parent_rdd_id,
                shuffle_id: dep_shuffle_id,
                num_output_partitions,
            } => {
                assert_eq!(*parent_rdd_id, parent_id);
                assert_eq!(*dep_shuffle_id, shuffle_id);
                assert_eq!(*num_output_partitions, 4);
            }
            _ => panic!("Expected Shuffle dependency, got Narrow"),
        }
    }

    #[test]
    fn test_shuffled_rdd_reads_from_manager() {
        // Given: data pre-written to the ShuffleManager
        let sm = Arc::new(ShuffleManager::new());
        let shuffle_id = sm.next_shuffle_id();

        // Write data for partition 0 of this shuffle
        sm.write(shuffle_id, 0, vec![to_dyn(100), to_dyn(200)]);

        let data = vec![vec![to_dyn(1)]];
        let base: Arc<dyn Rdd> = Arc::new(ParallelCollectionRdd::new(data).unwrap());

        let shuffled = ShuffledRdd::new(
            base.clone(),
            shuffle_id,
            2,
            None,
            sm.clone(),
        );

        // When: computing partition 0
        let partitions = shuffled.partitions();
        let result = shuffled.compute(&partitions[0]).unwrap();

        // Then: should read data from the shuffle manager
        let values: Vec<i32> = result.iter().map(|d| from_dyn(d)).collect();
        assert_eq!(values, vec![100, 200]);
    }

    #[test]
    fn test_shuffled_rdd_partition_count() {
        // Given: a ShuffledRdd with num_output_partitions = 5
        let sm = Arc::new(ShuffleManager::new());
        let shuffle_id = sm.next_shuffle_id();

        let data = vec![vec![to_dyn(1)]];
        let base: Arc<dyn Rdd> = Arc::new(ParallelCollectionRdd::new(data).unwrap());

        let shuffled = ShuffledRdd::new(
            base.clone(),
            shuffle_id,
            5,
            None,
            sm.clone(),
        );

        // When: checking partition count
        let num = shuffled.num_partitions();
        let parts = shuffled.partitions();

        // Then: should match num_output_partitions
        assert_eq!(num, 5);
        assert_eq!(parts.len(), 5);
    }
}
