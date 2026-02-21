use std::any::Any;
use std::io::BufRead;
use std::sync::Arc;

use mini_common::error::{MiniHadoopError, Result};

use crate::executor::ShuffleManager;
use crate::rdd::{
    DynData, FilterRdd, FlatMapRdd, MappedRdd, ParallelCollectionRdd, PartitionerFn, Rdd,
    ShuffledRdd,
};
use crate::scheduler::DagScheduler;

pub struct SparkContext {
    scheduler: Arc<DagScheduler>,
    shuffle_manager: Arc<ShuffleManager>,
}

pub struct RddHandle {
    rdd: Arc<dyn Rdd>,
    context: Arc<SparkContext>,
}

impl SparkContext {
    pub fn new() -> Arc<Self> {
        let shuffle_manager = Arc::new(ShuffleManager::new());
        let scheduler = Arc::new(DagScheduler::new(shuffle_manager.clone()));
        Arc::new(Self {
            scheduler,
            shuffle_manager,
        })
    }

    pub fn parallelize<T: Any + Send + Sync + Clone>(
        self: &Arc<Self>,
        data: Vec<T>,
        num_partitions: usize,
    ) -> Result<RddHandle> {
        if num_partitions == 0 {
            return Err(MiniHadoopError::Partition(
                "num_partitions must be > 0".into(),
            ));
        }
        let chunk_size = (data.len() + num_partitions - 1).max(1) / num_partitions.max(1);
        let partitions: Vec<Vec<DynData>> = if data.is_empty() {
            vec![vec![]]
        } else {
            data.chunks(chunk_size)
                .map(|chunk| {
                    chunk
                        .iter()
                        .map(|item| Arc::new(item.clone()) as DynData)
                        .collect()
                })
                .collect()
        };
        let rdd: Arc<dyn Rdd> = Arc::new(ParallelCollectionRdd::new(partitions)?);
        self.scheduler.register_rdd(rdd.clone());
        Ok(RddHandle {
            rdd,
            context: self.clone(),
        })
    }

    pub fn text_file(
        self: &Arc<Self>,
        path: &str,
        num_partitions: usize,
    ) -> Result<RddHandle> {
        if num_partitions == 0 {
            return Err(MiniHadoopError::Partition(
                "num_partitions must be > 0".into(),
            ));
        }
        let file = std::fs::File::open(path)?;
        let reader = std::io::BufReader::new(file);
        let lines: Vec<String> = reader
            .lines()
            .collect::<std::result::Result<Vec<_>, _>>()?;
        if lines.is_empty() {
            let rdd: Arc<dyn Rdd> = Arc::new(ParallelCollectionRdd::new(vec![vec![]])?);
            self.scheduler.register_rdd(rdd.clone());
            return Ok(RddHandle {
                rdd,
                context: self.clone(),
            });
        }
        let chunk_size = lines.len().div_ceil(num_partitions);
        let partitions: Vec<Vec<DynData>> = lines
            .chunks(chunk_size)
            .map(|chunk| {
                chunk
                    .iter()
                    .map(|line| Arc::new(line.clone()) as DynData)
                    .collect()
            })
            .collect();
        let rdd: Arc<dyn Rdd> = Arc::new(ParallelCollectionRdd::new(partitions)?);
        self.scheduler.register_rdd(rdd.clone());
        Ok(RddHandle {
            rdd,
            context: self.clone(),
        })
    }
}

impl RddHandle {
    pub fn map(
        self,
        f: impl Fn(DynData) -> DynData + Send + Sync + 'static,
    ) -> RddHandle {
        let new_rdd: Arc<dyn Rdd> = Arc::new(MappedRdd::new(self.rdd.clone(), Arc::new(f)));
        self.context.scheduler.register_rdd(new_rdd.clone());
        RddHandle {
            rdd: new_rdd,
            context: self.context,
        }
    }

    pub fn filter(
        self,
        f: impl Fn(&DynData) -> bool + Send + Sync + 'static,
    ) -> RddHandle {
        let new_rdd: Arc<dyn Rdd> = Arc::new(FilterRdd::new(self.rdd.clone(), Arc::new(f)));
        self.context.scheduler.register_rdd(new_rdd.clone());
        RddHandle {
            rdd: new_rdd,
            context: self.context,
        }
    }

    pub fn flat_map(
        self,
        f: impl Fn(DynData) -> Vec<DynData> + Send + Sync + 'static,
    ) -> RddHandle {
        let new_rdd: Arc<dyn Rdd> = Arc::new(FlatMapRdd::new(self.rdd.clone(), Arc::new(f)));
        self.context.scheduler.register_rdd(new_rdd.clone());
        RddHandle {
            rdd: new_rdd,
            context: self.context,
        }
    }

    pub fn reduce_by_key(
        self,
        f: impl Fn(DynData, DynData) -> DynData + Send + Sync + 'static,
        num_partitions: usize,
    ) -> RddHandle {
        let shuffle_id = self.context.shuffle_manager.next_shuffle_id();
        let num_parts = num_partitions;

        let partitioner = Arc::new(move |d: &DynData| -> usize {
            if let Some(pair) = d.downcast_ref::<(DynData, DynData)>() {
                if let Some(s) = pair.0.downcast_ref::<String>() {
                    use std::collections::hash_map::DefaultHasher;
                    use std::hash::{Hash, Hasher};
                    let mut hasher = DefaultHasher::new();
                    s.hash(&mut hasher);
                    (hasher.finish() as usize) % num_parts
                } else {
                    0
                }
            } else {
                0
            }
        });

        let shuffled = ShuffledRdd::new(
            self.rdd.clone(),
            shuffle_id,
            num_partitions,
            Some(Arc::new(f)),
            self.context.shuffle_manager.clone(),
        )
        .with_partitioner(partitioner as PartitionerFn);

        let new_rdd: Arc<dyn Rdd> = Arc::new(shuffled);
        self.context.scheduler.register_rdd(new_rdd.clone());
        RddHandle {
            rdd: new_rdd,
            context: self.context,
        }
    }

    pub fn collect(self) -> Result<Vec<DynData>> {
        let result = self.context.scheduler.run_job(self.rdd)?;
        Ok(result.into_iter().flatten().collect())
    }

    pub fn count(self) -> Result<usize> {
        let result = self.collect()?;
        Ok(result.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::NamedTempFile;

    #[test]
    fn test_spark_context_new() {
        // Given/When: creating a new SparkContext
        let sc = SparkContext::new();

        // Then: should create without panicking
        let _ = sc;
    }

    #[test]
    fn test_spark_context_parallelize() {
        // Given: a SparkContext
        let sc = SparkContext::new();

        // When: parallelizing [1, 2, 3, 4, 5] into 2 partitions and collecting
        let handle = sc.parallelize(vec![1, 2, 3, 4, 5], 2).unwrap();
        let result = handle.collect().unwrap();

        // Then: should return all 5 values
        let mut values: Vec<i32> = result
            .iter()
            .map(|d| *d.downcast_ref::<i32>().unwrap())
            .collect();
        values.sort();
        assert_eq!(values, vec![1, 2, 3, 4, 5]);
    }

    #[test]
    fn test_spark_context_text_file() {
        // Given: a temp file with two lines
        let mut tmp = NamedTempFile::new().unwrap();
        writeln!(tmp, "hello world").unwrap();
        writeln!(tmp, "foo bar").unwrap();

        let sc = SparkContext::new();

        // When: reading the file with 1 partition and collecting
        let handle = sc
            .text_file(tmp.path().to_str().unwrap(), 1)
            .unwrap();
        let result = handle.collect().unwrap();

        // Then: should return 2 lines
        let lines: Vec<String> = result
            .iter()
            .map(|d| d.downcast_ref::<String>().unwrap().clone())
            .collect();
        assert_eq!(lines.len(), 2);
        assert!(lines.contains(&"hello world".to_string()));
        assert!(lines.contains(&"foo bar".to_string()));
    }

    #[test]
    fn test_spark_context_text_file_not_found() {
        // Given: a SparkContext
        let sc = SparkContext::new();

        // When: reading a non-existent file
        let result = sc.text_file("/nonexistent/path/to/file.txt", 1);

        // Then: should return an error
        assert!(result.is_err());
    }
}
