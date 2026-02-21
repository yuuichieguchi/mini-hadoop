use clap::Parser;
use std::path::PathBuf;

#[derive(Parser)]
#[command(name = "benchmark")]
#[command(about = "Compare MapReduce and Spark word count performance")]
struct Cli {
    #[arg(long)]
    input: PathBuf,
    #[arg(long, default_value = "2")]
    num_partitions: usize,
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let result = mini_examples::run_benchmark(&cli.input, cli.num_partitions)?;

    println!("Engine          | Duration");
    println!("----------------|----------");
    println!("MapReduce       | {:?}", result.mapreduce_duration);
    println!("Spark           | {:?}", result.spark_duration);
    println!();
    println!(
        "Results match: {}",
        result.mapreduce_counts.len() == result.spark_counts.len()
            && result.mapreduce_counts.iter().all(|(k, v)| {
                result
                    .spark_counts
                    .get(k)
                    .is_some_and(|sv| i32::try_from(*v).ok() == Some(*sv))
            })
    );
    Ok(())
}
