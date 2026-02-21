use std::collections::HashMap;
use std::sync::Arc;

use mini_common::error::{MiniHadoopError, Result};

use crate::rdd::{Dependency, Rdd, RddId};

pub type StageId = usize;

#[derive(Debug, Clone, PartialEq)]
pub enum StageType {
    ShuffleMapStage,
    ResultStage,
}

#[derive(Debug, Clone)]
pub struct Stage {
    pub stage_id: StageId,
    pub rdd_id: RddId,
    pub stage_type: StageType,
    pub parents: Vec<StageId>,
    pub shuffle_id: Option<usize>,
    pub num_partitions: usize,
}

pub struct DagBuilder {
    rdd_registry: HashMap<RddId, Arc<dyn Rdd>>,
}

impl Default for DagBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl DagBuilder {
    pub fn new() -> Self {
        Self {
            rdd_registry: HashMap::new(),
        }
    }

    pub fn register_rdd(&mut self, rdd: Arc<dyn Rdd>) {
        self.rdd_registry.insert(rdd.id(), rdd);
    }

    pub fn build_stages(&self, final_rdd_id: RddId) -> Result<Vec<Stage>> {
        // (rdd_id, shuffle_id, num_partitions, parent_shuffle_ids)
        let mut shuffle_stages: Vec<(RddId, usize, usize, Vec<usize>)> = vec![];
        // shuffle_id -> index in shuffle_stages
        let mut visited_shuffles: HashMap<usize, usize> = HashMap::new();

        let direct_parent_shuffles = self.visit(
            final_rdd_id,
            &mut shuffle_stages,
            &mut visited_shuffles,
        )?;

        // Build Stage objects: ShuffleMapStages first, then ResultStage
        let mut stages = Vec::new();
        let mut shuffle_id_to_stage_id: HashMap<usize, StageId> = HashMap::new();

        for (i, (rdd_id, shuffle_id, num_partitions, ref parent_shuffle_ids)) in
            shuffle_stages.iter().enumerate()
        {
            let parent_stage_ids: Vec<StageId> = parent_shuffle_ids
                .iter()
                .filter_map(|sid| shuffle_id_to_stage_id.get(sid).copied())
                .collect();
            shuffle_id_to_stage_id.insert(*shuffle_id, i);
            stages.push(Stage {
                stage_id: i,
                rdd_id: *rdd_id,
                stage_type: StageType::ShuffleMapStage,
                parents: parent_stage_ids,
                shuffle_id: Some(*shuffle_id),
                num_partitions: *num_partitions,
            });
        }

        let final_rdd = self.rdd_registry.get(&final_rdd_id).ok_or_else(|| {
            MiniHadoopError::NotFound(format!("RDD {} not found in registry", final_rdd_id))
        })?;
        let result_parent_stage_ids: Vec<StageId> = direct_parent_shuffles
            .iter()
            .filter_map(|sid| shuffle_id_to_stage_id.get(sid).copied())
            .collect();
        stages.push(Stage {
            stage_id: stages.len(),
            rdd_id: final_rdd_id,
            stage_type: StageType::ResultStage,
            parents: result_parent_stage_ids,
            shuffle_id: None,
            num_partitions: final_rdd.num_partitions(),
        });

        Ok(stages)
    }

    /// Recursively visit the RDD lineage to find shuffle boundaries.
    /// Returns the list of shuffle_ids that are direct shuffle parents of the
    /// stage containing `rdd_id`.
    fn visit(
        &self,
        rdd_id: RddId,
        shuffle_stages: &mut Vec<(RddId, usize, usize, Vec<usize>)>,
        visited_shuffles: &mut HashMap<usize, usize>,
    ) -> Result<Vec<usize>> {
        let rdd = self.rdd_registry.get(&rdd_id).ok_or_else(|| {
            MiniHadoopError::NotFound(format!("RDD {} not found in registry", rdd_id))
        })?;
        let mut parent_shuffle_ids = Vec::new();

        for dep in rdd.dependencies() {
            match dep {
                Dependency::Narrow { parent_rdd_id } => {
                    // Continue tracing within the same stage
                    let grandparent_shuffles =
                        self.visit(parent_rdd_id, shuffle_stages, visited_shuffles)?;
                    parent_shuffle_ids.extend(grandparent_shuffles);
                }
                Dependency::Shuffle {
                    parent_rdd_id,
                    shuffle_id,
                    ..
                } => {
                    if !visited_shuffles.contains_key(&shuffle_id) {
                        // Recursively visit the parent to find its shuffle parents
                        let grandparent_shuffles =
                            self.visit(parent_rdd_id, shuffle_stages, visited_shuffles)?;
                        let parent_rdd =
                            self.rdd_registry.get(&parent_rdd_id).ok_or_else(|| {
                                MiniHadoopError::NotFound(format!(
                                    "RDD {} not found in registry",
                                    parent_rdd_id
                                ))
                            })?;
                        let idx = shuffle_stages.len();
                        shuffle_stages.push((
                            parent_rdd_id,
                            shuffle_id,
                            parent_rdd.num_partitions(),
                            grandparent_shuffles,
                        ));
                        visited_shuffles.insert(shuffle_id, idx);
                    }
                    parent_shuffle_ids.push(shuffle_id);
                }
            }
        }

        Ok(parent_shuffle_ids)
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

    /// Helper: create a ParallelCollectionRdd with `n` partitions, each containing one element.
    fn make_base_rdd(n: usize) -> Arc<dyn Rdd> {
        let data: Vec<Vec<DynData>> = (0..n).map(|i| vec![to_dyn(i as i32)]).collect();
        Arc::new(ParallelCollectionRdd::new(data).unwrap())
    }

    /// Helper: register a full RDD lineage into DagBuilder by walking dependencies.
    fn register_lineage(builder: &mut DagBuilder, rdd: &Arc<dyn Rdd>, registry: &HashMap<RddId, Arc<dyn Rdd>>) {
        builder.register_rdd(rdd.clone());
        for dep in rdd.dependencies() {
            let parent_id = match &dep {
                crate::rdd::Dependency::Narrow { parent_rdd_id } => *parent_rdd_id,
                crate::rdd::Dependency::Shuffle { parent_rdd_id, .. } => *parent_rdd_id,
            };
            if let Some(parent) = registry.get(&parent_id) {
                register_lineage(builder, parent, registry);
            }
        }
    }

    // ==================== DagBuilder Tests ====================

    #[test]
    fn test_dag_no_shuffle_single_stage() {
        // Given: parallelize -> map -> filter (all narrow dependencies)
        let base = make_base_rdd(3);
        let mapped: Arc<dyn Rdd> = Arc::new(MappedRdd::new(
            base.clone(),
            Arc::new(|d: DynData| d),
        ));
        let filtered: Arc<dyn Rdd> = Arc::new(FilterRdd::new(
            mapped.clone(),
            Arc::new(|_: &DynData| true),
        ));

        // When: building stages from the final RDD
        let mut builder = DagBuilder::new();
        builder.register_rdd(base.clone());
        builder.register_rdd(mapped.clone());
        builder.register_rdd(filtered.clone());

        let stages = builder.build_stages(filtered.id()).unwrap();

        // Then: should produce exactly 1 stage (ResultStage)
        assert_eq!(stages.len(), 1);
        assert_eq!(stages[0].stage_type, StageType::ResultStage);
        assert_eq!(stages[0].rdd_id, filtered.id());
        assert!(stages[0].parents.is_empty());
        assert_eq!(stages[0].shuffle_id, None);
    }

    #[test]
    fn test_dag_one_shuffle_two_stages() {
        // Given: parallelize -> ShuffledRdd (one shuffle boundary)
        let sm = Arc::new(ShuffleManager::new());
        let shuffle_id = sm.next_shuffle_id();

        let base = make_base_rdd(2);
        let shuffled: Arc<dyn Rdd> = Arc::new(ShuffledRdd::new(
            base.clone(),
            shuffle_id,
            4,
            None,
            sm.clone(),
        ));

        // When: building stages
        let mut builder = DagBuilder::new();
        builder.register_rdd(base.clone());
        builder.register_rdd(shuffled.clone());

        let stages = builder.build_stages(shuffled.id()).unwrap();

        // Then: should produce 2 stages [ShuffleMapStage, ResultStage]
        assert_eq!(stages.len(), 2);
        assert_eq!(stages[0].stage_type, StageType::ShuffleMapStage);
        assert_eq!(stages[1].stage_type, StageType::ResultStage);
    }

    #[test]
    fn test_dag_topological_order() {
        // Given: parallelize -> ShuffledRdd (parent stage before child)
        let sm = Arc::new(ShuffleManager::new());
        let shuffle_id = sm.next_shuffle_id();

        let base = make_base_rdd(2);
        let shuffled: Arc<dyn Rdd> = Arc::new(ShuffledRdd::new(
            base.clone(),
            shuffle_id,
            3,
            None,
            sm.clone(),
        ));

        // When: building stages
        let mut builder = DagBuilder::new();
        builder.register_rdd(base.clone());
        builder.register_rdd(shuffled.clone());

        let stages = builder.build_stages(shuffled.id()).unwrap();

        // Then: parent stages should come before child stages
        assert!(stages.len() >= 2);
        // The ShuffleMapStage (parent) should have a lower stage_id than the ResultStage (child)
        let shuffle_map_stage = &stages[0];
        let result_stage = &stages[1];
        assert!(shuffle_map_stage.stage_id < result_stage.stage_id);
        // The ResultStage should list the ShuffleMapStage as its parent
        assert!(result_stage.parents.contains(&shuffle_map_stage.stage_id));
    }

    #[test]
    fn test_dag_multiple_shuffles_three_stages() {
        // Given: parallelize -> ShuffledRdd1 -> ShuffledRdd2 (two shuffle boundaries)
        let sm = Arc::new(ShuffleManager::new());
        let shuffle_id1 = sm.next_shuffle_id();
        let shuffle_id2 = sm.next_shuffle_id();

        let base = make_base_rdd(2);
        let shuffled1: Arc<dyn Rdd> = Arc::new(ShuffledRdd::new(
            base.clone(),
            shuffle_id1,
            3,
            None,
            sm.clone(),
        ));
        let shuffled2: Arc<dyn Rdd> = Arc::new(ShuffledRdd::new(
            shuffled1.clone(),
            shuffle_id2,
            2,
            None,
            sm.clone(),
        ));

        // When: building stages
        let mut builder = DagBuilder::new();
        builder.register_rdd(base.clone());
        builder.register_rdd(shuffled1.clone());
        builder.register_rdd(shuffled2.clone());

        let stages = builder.build_stages(shuffled2.id()).unwrap();

        // Then: should produce 3 stages
        assert_eq!(stages.len(), 3);
        assert_eq!(stages[0].stage_type, StageType::ShuffleMapStage);
        assert_eq!(stages[1].stage_type, StageType::ShuffleMapStage);
        assert_eq!(stages[2].stage_type, StageType::ResultStage);
    }

    #[test]
    fn test_dag_shuffle_id_accuracy() {
        // Given: parallelize -> ShuffledRdd with a specific shuffle_id
        let sm = Arc::new(ShuffleManager::new());
        let shuffle_id = sm.next_shuffle_id();

        let base = make_base_rdd(2);
        let shuffled: Arc<dyn Rdd> = Arc::new(ShuffledRdd::new(
            base.clone(),
            shuffle_id,
            4,
            None,
            sm.clone(),
        ));

        // When: building stages
        let mut builder = DagBuilder::new();
        builder.register_rdd(base.clone());
        builder.register_rdd(shuffled.clone());

        let stages = builder.build_stages(shuffled.id()).unwrap();

        // Then: the ShuffleMapStage should carry the correct shuffle_id
        let shuffle_map_stage = stages
            .iter()
            .find(|s| s.stage_type == StageType::ShuffleMapStage)
            .expect("Should have a ShuffleMapStage");
        assert_eq!(shuffle_map_stage.shuffle_id, Some(shuffle_id));
    }

    #[test]
    fn test_dag_partition_count() {
        // Given: parallelize(2 partitions) -> ShuffledRdd(4 output partitions)
        let sm = Arc::new(ShuffleManager::new());
        let shuffle_id = sm.next_shuffle_id();

        let base = make_base_rdd(2);
        let shuffled: Arc<dyn Rdd> = Arc::new(ShuffledRdd::new(
            base.clone(),
            shuffle_id,
            4,
            None,
            sm.clone(),
        ));

        // When: building stages
        let mut builder = DagBuilder::new();
        builder.register_rdd(base.clone());
        builder.register_rdd(shuffled.clone());

        let stages = builder.build_stages(shuffled.id()).unwrap();

        // Then: ShuffleMapStage should have 2 partitions (from base), ResultStage should have 4
        let shuffle_map_stage = stages
            .iter()
            .find(|s| s.stage_type == StageType::ShuffleMapStage)
            .expect("Should have a ShuffleMapStage");
        assert_eq!(shuffle_map_stage.num_partitions, 2);

        let result_stage = stages
            .iter()
            .find(|s| s.stage_type == StageType::ResultStage)
            .expect("Should have a ResultStage");
        assert_eq!(result_stage.num_partitions, 4);
    }
}
