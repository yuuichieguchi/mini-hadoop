use dashmap::DashMap;
use std::sync::Arc;

use mini_common::error::{MiniHadoopError, Result};

use crate::dag::{DagBuilder, StageId, StageType};
use crate::executor::{LocalExecutor, ShuffleManager, SparkTask, TaskResult};
use crate::rdd::{Dependency, DynData, Partition, PartitionerFn, Rdd, RddId};

#[derive(Debug, Clone, PartialEq)]
pub enum StageStatus {
    Waiting,
    Running,
    Completed,
    Failed,
}

pub struct DagScheduler {
    executor: Arc<LocalExecutor>,
    #[allow(dead_code)]
    shuffle_manager: Arc<ShuffleManager>,
    rdd_registry: DashMap<RddId, Arc<dyn Rdd>>,
    stage_statuses: DashMap<StageId, StageStatus>,
}

impl DagScheduler {
    pub fn new(shuffle_manager: Arc<ShuffleManager>) -> Self {
        let executor = Arc::new(LocalExecutor::new(shuffle_manager.clone()));
        Self {
            executor,
            shuffle_manager,
            rdd_registry: DashMap::new(),
            stage_statuses: DashMap::new(),
        }
    }

    pub fn register_rdd(&self, rdd: Arc<dyn Rdd>) {
        self.rdd_registry.insert(rdd.id(), rdd);
    }

    pub fn run_job(&self, final_rdd: Arc<dyn Rdd>) -> Result<Vec<Vec<DynData>>> {
        // 1. Build DAG from all registered RDDs
        let mut dag_builder = DagBuilder::new();
        for entry in self.rdd_registry.iter() {
            dag_builder.register_rdd(entry.value().clone());
        }

        let stages = dag_builder.build_stages(final_rdd.id())?;

        // 2. Execute stages in topological order
        let mut result_partitions: Vec<Vec<DynData>> = Vec::new();

        for stage in &stages {
            self.stage_statuses
                .insert(stage.stage_id, StageStatus::Running);

            let rdd = self
                .rdd_registry
                .get(&stage.rdd_id)
                .ok_or_else(|| {
                    MiniHadoopError::NotFound(format!("RDD {} not found", stage.rdd_id))
                })?
                .value()
                .clone();

            match stage.stage_type {
                StageType::ShuffleMapStage => {
                    let shuffle_id = stage.shuffle_id.expect("ShuffleMapStage must have shuffle_id");
                    let (num_output_partitions, partitioner) =
                        self.find_shuffle_info(shuffle_id)?;
                    for part_idx in 0..stage.num_partitions {
                        let partition = Partition {
                            index: part_idx,
                            rdd_id: rdd.id(),
                        };
                        let task = SparkTask::ShuffleMapTask {
                            stage_id: stage.stage_id,
                            partition,
                            rdd: rdd.clone(),
                            shuffle_id,
                            num_output_partitions,
                            partitioner: partitioner.clone(),
                        };
                        self.executor.execute_task(task)?;
                    }
                }
                StageType::ResultStage => {
                    for part_idx in 0..stage.num_partitions {
                        let partition = Partition {
                            index: part_idx,
                            rdd_id: rdd.id(),
                        };
                        let task = SparkTask::ResultTask {
                            stage_id: stage.stage_id,
                            partition,
                            rdd: rdd.clone(),
                        };
                        if let TaskResult::ResultTaskOutput(data) =
                            self.executor.execute_task(task)?
                        {
                            result_partitions.push(data);
                        }
                    }
                }
            }

            self.stage_statuses
                .insert(stage.stage_id, StageStatus::Completed);
        }

        Ok(result_partitions)
    }

    /// Find the num_output_partitions and optional partitioner for a given
    /// shuffle_id by searching through registered RDDs for one with a Shuffle
    /// dependency matching the shuffle_id.
    fn find_shuffle_info(
        &self,
        shuffle_id: usize,
    ) -> Result<(usize, Option<PartitionerFn>)> {
        for entry in self.rdd_registry.iter() {
            for dep in entry.value().dependencies() {
                if let Dependency::Shuffle {
                    shuffle_id: sid,
                    num_output_partitions,
                    ..
                } = dep
                {
                    if sid == shuffle_id {
                        let partitioner = entry.value().partitioner();
                        return Ok((num_output_partitions, partitioner));
                    }
                }
            }
        }
        Err(MiniHadoopError::NotFound(format!(
            "no RDD found with Shuffle dependency for shuffle_id={}",
            shuffle_id
        )))
    }

    /// Returns the status of a stage, if it exists.
    pub fn stage_status(&self, stage_id: StageId) -> Option<StageStatus> {
        self.stage_statuses.get(&stage_id).map(|s| s.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::ShuffleManager;
    use crate::rdd::{
        DynData, FilterRdd, MappedRdd, ParallelCollectionRdd, ShuffledRdd,
    };

    fn to_dyn(val: i32) -> DynData {
        Arc::new(val) as DynData
    }

    fn from_dyn(data: &DynData) -> i32 {
        *data.downcast_ref::<i32>().unwrap()
    }

    // ==================== Happy Path ====================

    #[test]
    fn test_scheduler_simple_collect() {
        // Given: a ParallelCollectionRdd with [1, 2, 3] in 1 partition
        let sm = Arc::new(ShuffleManager::new());
        let scheduler = DagScheduler::new(sm.clone());

        let data = vec![vec![to_dyn(1), to_dyn(2), to_dyn(3)]];
        let rdd: Arc<dyn Rdd> = Arc::new(ParallelCollectionRdd::new(data).unwrap());

        scheduler.register_rdd(rdd.clone());

        // When: running a job on the RDD
        let result = scheduler.run_job(rdd.clone()).unwrap();

        // Then: should return 1 partition with [1, 2, 3]
        assert_eq!(result.len(), 1);
        let values: Vec<i32> = result[0].iter().map(|d| from_dyn(d)).collect();
        assert_eq!(values, vec![1, 2, 3]);
    }

    #[test]
    fn test_scheduler_map_collect() {
        // Given: parallelize [1, 2, 3] -> map(x * 2)
        let sm = Arc::new(ShuffleManager::new());
        let scheduler = DagScheduler::new(sm.clone());

        let data = vec![vec![to_dyn(1), to_dyn(2), to_dyn(3)]];
        let base: Arc<dyn Rdd> = Arc::new(ParallelCollectionRdd::new(data).unwrap());
        let mapped: Arc<dyn Rdd> = Arc::new(MappedRdd::new(
            base.clone(),
            Arc::new(|d: DynData| -> DynData {
                let val = *d.downcast_ref::<i32>().unwrap();
                Arc::new(val * 2) as DynData
            }),
        ));

        scheduler.register_rdd(base.clone());
        scheduler.register_rdd(mapped.clone());

        // When: running a job on the mapped RDD
        let result = scheduler.run_job(mapped.clone()).unwrap();

        // Then: should return [2, 4, 6]
        assert_eq!(result.len(), 1);
        let values: Vec<i32> = result[0].iter().map(|d| from_dyn(d)).collect();
        assert_eq!(values, vec![2, 4, 6]);
    }

    #[test]
    fn test_scheduler_filter_collect() {
        // Given: parallelize [1, 2, 3, 4, 5, 6] -> filter(even)
        let sm = Arc::new(ShuffleManager::new());
        let scheduler = DagScheduler::new(sm.clone());

        let data = vec![vec![
            to_dyn(1),
            to_dyn(2),
            to_dyn(3),
            to_dyn(4),
            to_dyn(5),
            to_dyn(6),
        ]];
        let base: Arc<dyn Rdd> = Arc::new(ParallelCollectionRdd::new(data).unwrap());
        let filtered: Arc<dyn Rdd> = Arc::new(FilterRdd::new(
            base.clone(),
            Arc::new(|d: &DynData| -> bool {
                let val = *d.downcast_ref::<i32>().unwrap();
                val % 2 == 0
            }),
        ));

        scheduler.register_rdd(base.clone());
        scheduler.register_rdd(filtered.clone());

        // When: running a job on the filtered RDD
        let result = scheduler.run_job(filtered.clone()).unwrap();

        // Then: should return [2, 4, 6]
        assert_eq!(result.len(), 1);
        let values: Vec<i32> = result[0].iter().map(|d| from_dyn(d)).collect();
        assert_eq!(values, vec![2, 4, 6]);
    }

    // ==================== Shuffle ====================

    #[test]
    fn test_scheduler_shuffle_reduce() {
        // Given: parallelize [1, 2, 3] -> ShuffledRdd with 1 output partition
        let sm = Arc::new(ShuffleManager::new());
        let shuffle_id = sm.next_shuffle_id();
        let scheduler = DagScheduler::new(sm.clone());

        let data = vec![vec![to_dyn(1), to_dyn(2), to_dyn(3)]];
        let base: Arc<dyn Rdd> = Arc::new(ParallelCollectionRdd::new(data).unwrap());
        let shuffled: Arc<dyn Rdd> = Arc::new(ShuffledRdd::new(
            base.clone(),
            shuffle_id,
            1,
            None,
            sm.clone(),
        ));

        scheduler.register_rdd(base.clone());
        scheduler.register_rdd(shuffled.clone());

        // When: running a job on the shuffled RDD
        let result = scheduler.run_job(shuffled.clone()).unwrap();

        // Then: with 1 output partition, all data should be in partition 0
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].len(), 3);
    }

    // ==================== Stage Status ====================

    #[test]
    fn test_scheduler_stage_status_transitions() {
        // Given: a simple job with no shuffles (1 stage)
        let sm = Arc::new(ShuffleManager::new());
        let scheduler = DagScheduler::new(sm.clone());

        let data = vec![vec![to_dyn(1), to_dyn(2)]];
        let rdd: Arc<dyn Rdd> = Arc::new(ParallelCollectionRdd::new(data).unwrap());

        scheduler.register_rdd(rdd.clone());

        // When: running the job
        let _result = scheduler.run_job(rdd.clone()).unwrap();

        // Then: all stages should be Completed
        // Stage 0 (ResultStage) should exist and be Completed
        let status = scheduler.stage_status(0);
        assert_eq!(
            status,
            Some(StageStatus::Completed),
            "Stage 0 should be Completed after successful run"
        );
    }

    #[test]
    fn test_scheduler_execution_order() {
        // Given: a job with a shuffle (2 stages)
        let sm = Arc::new(ShuffleManager::new());
        let shuffle_id = sm.next_shuffle_id();
        let scheduler = DagScheduler::new(sm.clone());

        let data = vec![vec![to_dyn(10), to_dyn(20)]];
        let base: Arc<dyn Rdd> = Arc::new(ParallelCollectionRdd::new(data).unwrap());
        let shuffled: Arc<dyn Rdd> = Arc::new(ShuffledRdd::new(
            base.clone(),
            shuffle_id,
            1,
            None,
            sm.clone(),
        ));

        scheduler.register_rdd(base.clone());
        scheduler.register_rdd(shuffled.clone());

        // When: running the job
        let result = scheduler.run_job(shuffled.clone()).unwrap();

        // Then: ShuffleMapStage must have executed before ResultStage
        // Verify data is available in ShuffleManager (written by ShuffleMapStage)
        let shuffle_data = sm.read(shuffle_id, 0).unwrap();
        assert!(
            !shuffle_data.is_empty(),
            "ShuffleManager should contain data after ShuffleMapStage executes"
        );

        // And: result should contain all data
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].len(), 2);
    }

    // ==================== Edge Cases ====================

    #[test]
    fn test_scheduler_empty_rdd() {
        // Given: a ParallelCollectionRdd with 1 partition containing no elements
        let sm = Arc::new(ShuffleManager::new());
        let scheduler = DagScheduler::new(sm.clone());

        let data = vec![vec![]];
        let rdd: Arc<dyn Rdd> = Arc::new(ParallelCollectionRdd::new(data).unwrap());

        scheduler.register_rdd(rdd.clone());

        // When: running a job on the empty-data RDD
        let result = scheduler.run_job(rdd.clone()).unwrap();

        // Then: should return 1 partition with empty data
        assert_eq!(result.len(), 1);
        assert!(
            result[0].is_empty(),
            "Partition 0 should be empty, but had {} elements",
            result[0].len()
        );
    }
}
