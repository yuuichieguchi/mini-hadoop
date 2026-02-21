# mini-hadoop

A minimal implementation of Hadoop ecosystem in Rust for educational purposes

![Rust](https://img.shields.io/badge/Rust-2021_Edition-orange?logo=rust)
![Tests](https://img.shields.io/badge/tests-204_passed-brightgreen)
![Clippy](https://img.shields.io/badge/clippy-zero_warnings_(lib)-brightgreen)
![License](https://img.shields.io/badge/license-MIT-blue)

---

## What is this?

An educational Rust implementation of the three core components of the Hadoop ecosystem: MapReduce, Spark, and HDFS. The project uses gRPC (tonic/prost) for inter-component communication and DashMap for lock-free concurrent state management. Designed to be readable and self-contained at approximately 9,000 lines of Rust code.

---

## Learning Guide

### Recommended Reading Order

Start with the shared foundation, then explore each distributed system independently:

1. **`mini-common`** — Read `error.rs` → `types.rs` → `config.rs` to understand the shared vocabulary (KeyValue, TaskId, error types)
2. **`mini-mapreduce`** — Start with `job.rs` (Mapper/Reducer traits), then `coordinator/scheduler.rs` (task lifecycle), then `worker/executor.rs` (map/reduce execution)
3. **`mini-spark`** — Start with `context.rs` (SparkContext API), then `rdd/mod.rs` (Rdd trait and lazy evaluation), then `dag/mod.rs` (stage splitting), then `executor/mod.rs` (task execution)
4. **`mini-hdfs`** — Start with `client.rs` (high-level API), then `namenode/state.rs` (metadata management), then `datanode/storage.rs` (block storage)

Each crate is self-contained — feel free to jump to whichever system interests you most.

### Learning by Tests

End-to-end tests are the best entry point to understand how each component works:

```bash
# See MapReduce job lifecycle from submission to completion
cargo test -p mini-mapreduce --test mapreduce_e2e -- --nocapture

# See Spark RDD transformations and DAG execution
cargo test -p mini-spark --test spark_e2e -- --nocapture

# See HDFS file operations (put/get/ls/rm) with NameNode and DataNode
cargo test -p mini-hdfs --test hdfs_e2e -- --nocapture
```

### Exercises

Try extending the project to deepen your understanding:

- **Beginner**: Write a new Mapper/Reducer (e.g., character frequency counter) and run it with the existing CLI
- **Intermediate**: Add a new RDD transformation (e.g., `group_by_key`, `sort_by_key`) to mini-spark
- **Advanced**: Compare the implementation with the original papers — [MapReduce (2004)](https://research.google/pubs/pub62/), [Spark (2012)](https://www.usenix.org/conference/nsdi12/technical-sessions/presentation/zaharia), [GFS (2003)](https://research.google/pubs/pub51/)

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                         mini-examples                              │
│           (mapreduce_wordcount, spark_wordcount, benchmark)         │
└──────────┬──────────────────┬───────────────────┬───────────────────┘
           │                  │                   │
           ▼                  ▼                   ▼
┌──────────────────┐ ┌────────────────┐ ┌─────────────────────┐
│  mini-mapreduce  │ │   mini-spark   │ │     mini-hdfs       │
│                  │ │                │ │                     │
│  coordinator/    │ │  context       │ │  namenode/          │
│    scheduler     │ │  rdd/          │ │    metadata, state  │
│    state         │ │    filter      │ │    service          │
│    service       │ │    flat_map    │ │  datanode/          │
│  worker/         │ │    mapped      │ │    storage          │
│    executor      │ │    parallel_   │ │    service          │
│    shuffle       │ │    collection  │ │  client             │
│    io            │ │    shuffled    │ │                     │
│  job, partition  │ │  dag/          │ │                     │
│  word_count      │ │  scheduler/    │ │                     │
│                  │ │  executor/     │ │                     │
└────────┬─────────┘ └───────┬────────┘ └──────────┬──────────┘
         │                   │                     │
         ▼                   ▼                     ▼
┌─────────────────────────────────────────────────────────────────────┐
│                         mini-common                                │
│             (types, error, config — shared across all crates)      │
└─────────────────────────────────────────────────────────────────────┘
```

| Real System | mini-hadoop | Notes |
|---|---|---|
| Hadoop MapReduce | `mini-mapreduce` | Poll-based task assignment, atomic claiming via DashMap |
| Apache Spark | `mini-spark` | DAG-based lazy evaluation, in-memory shuffle |
| HDFS | `mini-hdfs` | gRPC streaming for block transfer, configurable replication |
| YARN | N/A | Resource management is simplified into each component |

---

## Quick Start

### Prerequisites

- Rust 1.70+ (`rustup` recommended)
- Protocol Buffers compiler (`protoc`)

### Build

```bash
cargo build --release
```

### MapReduce Word Count

```bash
echo "hello world hello" > input1.txt
echo "rust world hello" > input2.txt
cargo run --bin mapreduce_wordcount -- \
    --input input1.txt --input input2.txt \
    --num-reduce 2 \
    --output-dir ./output
```

```
hello   3
world   2
rust    1
```

### Spark Word Count

```bash
cargo run --bin spark_wordcount -- \
    --input input.txt \
    --num-partitions 2
```

```
hello   3
world   2
rust    1
```

### Benchmark (MapReduce vs Spark)

```bash
cargo run --bin benchmark -- \
    --input input.txt \
    --num-partitions 2
```

```
Engine          | Duration
----------------|----------
MapReduce       | 12.345ms
Spark           | 3.456ms

Results match: true
```

---

## API Examples

### MapReduce: Custom Mapper and Reducer

```rust
use mini_mapreduce::job::{Mapper, Reducer};
use mini_common::types::KeyValue;

struct WordCountMapper;

impl Mapper for WordCountMapper {
    fn map(&self, _key: &[u8], value: &[u8]) -> Vec<KeyValue> {
        let text = String::from_utf8_lossy(value);
        text.split_whitespace()
            .map(|word| KeyValue::new(
                word.to_lowercase().into_bytes(),
                b"1".to_vec(),
            ))
            .collect()
    }
}

struct WordCountReducer;

impl Reducer for WordCountReducer {
    fn reduce(&self, _key: &[u8], values: Vec<&[u8]>) -> Vec<Vec<u8>> {
        let count = values.len();
        vec![count.to_string().into_bytes()]
    }
}
```

### Spark: Word Count Pipeline

```rust
use mini_spark::context::SparkContext;
use mini_spark::rdd::DynData;
use std::sync::Arc;

let sc = SparkContext::new();
let result = sc
    .text_file("input.txt", 2)?
    .flat_map(|line| {
        let s = line.downcast_ref::<String>().unwrap();
        s.split_whitespace()
            .map(|w| {
                Arc::new((
                    Arc::new(w.to_string()) as DynData,
                    Arc::new(1i32) as DynData,
                )) as DynData
            })
            .collect()
    })
    .reduce_by_key(
        |a, b| {
            let va = *a.downcast_ref::<i32>().unwrap();
            let vb = *b.downcast_ref::<i32>().unwrap();
            Arc::new(va + vb) as DynData
        },
        2,
    )
    .collect()?;
```

### HDFS: File Operations

```rust
use mini_hdfs::client::HdfsClient;
use std::path::Path;

let client = HdfsClient::connect("http://127.0.0.1:9000").await?;

// Upload a file
client.put(Path::new("local.txt"), "/data/file.txt").await?;

// Download a file
client.get("/data/file.txt", Path::new("downloaded.txt")).await?;

// List directory
let entries = client.ls("/data").await?;
for entry in &entries {
    println!("{} ({})", entry.name, if entry.is_directory { "dir" } else { "file" });
}

// Delete a file
client.rm("/data/file.txt").await?;
```

---

## Project Structure

```
mini-hadoop/
├── proto/
│   ├── mapreduce.proto          # MapReduce gRPC service definition
│   ├── spark.proto              # Spark executor gRPC service definition
│   └── hdfs.proto               # HDFS NameNode/DataNode gRPC service definition
├── crates/
│   ├── mini-common/             # Shared types, errors, and configuration
│   │   └── src/
│   │       ├── config.rs        # CoordinatorConfig, WorkerConfig, JobConfig
│   │       ├── error.rs         # MiniHadoopError with thiserror
│   │       └── types.rs         # KeyValue, TaskId, JobId, WorkerId
│   ├── mini-mapreduce/          # Hadoop MapReduce implementation
│   │   ├── build.rs             # Protobuf code generation
│   │   ├── src/
│   │   │   ├── job.rs           # Mapper/Reducer traits
│   │   │   ├── word_count.rs    # Built-in WordCount implementation
│   │   │   ├── partition.rs     # Hash partitioning
│   │   │   ├── coordinator/     # Job coordination (scheduler, state, gRPC service)
│   │   │   └── worker/          # Task execution (executor, shuffle, I/O)
│   │   └── tests/
│   │       └── mapreduce_e2e.rs # End-to-end tests with fault tolerance
│   ├── mini-spark/              # Apache Spark implementation
│   │   ├── build.rs             # Protobuf code generation
│   │   ├── src/
│   │   │   ├── context.rs       # SparkContext entry point
│   │   │   ├── rdd/             # RDD types (map, filter, flat_map, shuffle)
│   │   │   ├── dag/             # DAG builder and stage splitting
│   │   │   ├── scheduler/       # DAG scheduler
│   │   │   └── executor/        # Local executor with shuffle manager
│   │   └── tests/
│   │       └── spark_e2e.rs     # End-to-end tests for RDD operations
│   ├── mini-hdfs/               # HDFS implementation
│   │   ├── build.rs             # Protobuf code generation
│   │   ├── src/
│   │   │   ├── client.rs        # HdfsClient (connect/put/get/ls/rm)
│   │   │   ├── namenode/        # Metadata management and gRPC service
│   │   │   └── datanode/        # Block storage and streaming gRPC service
│   │   └── tests/
│   │       └── hdfs_e2e.rs      # End-to-end tests for file operations
│   └── mini-examples/           # CLI binaries and integration examples
│       ├── src/
│       │   └── bin/
│       │       ├── mapreduce_wordcount.rs
│       │       ├── spark_wordcount.rs
│       │       └── benchmark.rs
│       └── tests/               # Cross-component integration tests
│           ├── mapreduce_example.rs
│           └── spark_example.rs
├── Cargo.toml                   # Workspace configuration
└── README.md
```

---

## Testing

```bash
# Run all tests
cargo test

# Run tests for a specific crate
cargo test -p mini-mapreduce
cargo test -p mini-spark
cargo test -p mini-hdfs

# Run with output
cargo test -- --nocapture
```

204 tests covering:

- Unit tests for every module
- Integration tests for MapReduce, Spark, and HDFS
- End-to-end tests including fault tolerance
- Built with TDD methodology (Red-Green-Refactor)

---

## Implementation Status

### Implemented

| Component | Feature | Description |
|---|---|---|
| MapReduce | Mapper/Reducer traits | User-defined map and reduce functions |
| MapReduce | Coordinator | gRPC-based job and task management |
| MapReduce | Worker | Map/reduce execution with shuffle |
| MapReduce | Hash partitioning | Deterministic key-to-partition mapping |
| MapReduce | Fault tolerance | Task reassignment on worker failure |
| Spark | RDD abstraction | Lazy transformations (map, filter, flat_map, reduce_by_key) |
| Spark | DAG scheduling | Stage splitting at shuffle boundaries |
| Spark | In-memory shuffle | DashMap-based shuffle data exchange |
| Spark | SparkContext | Entry point with text_file and parallelize |
| HDFS | NameNode | In-memory metadata, block allocation, DataNode registry |
| HDFS | DataNode | Disk-backed block storage with streaming gRPC |
| HDFS | Client | High-level API (put/get/ls/rm) |
| HDFS | Block replication | Configurable replication factor |

### Not Implemented

| Feature | Rationale |
|---|---|
| YARN | Resource management simplified into each component |
| Speculative execution | Out of scope for educational implementation |
| Multi-node deployment | All components run in a single process |
| Data locality | No real cluster, so locality optimization is N/A |
| Checkpointing | Spark RDD lineage-based recovery not implemented |
| HDFS federation | Single NameNode is sufficient for learning |
| Security (Kerberos) | Authentication/authorization not in scope |

---

## Key Dependencies

| Crate | Purpose |
|---|---|
| `tokio` | Async runtime |
| `tonic` / `prost` | gRPC framework and Protocol Buffers |
| `dashmap` | Concurrent hash map for shared state |
| `clap` | CLI argument parsing |
| `thiserror` / `anyhow` | Error handling |
| `tracing` | Structured logging |
| `serde` / `bincode` | Serialization for shuffle data |
| `uuid` | Unique ID generation |

---

## License

MIT
