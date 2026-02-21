use clap::Parser;
use std::path::PathBuf;

#[derive(Parser)]
#[command(name = "spark_wordcount")]
#[command(about = "Run Spark word count")]
struct Cli {
    #[arg(long)]
    input: PathBuf,
    #[arg(long, default_value = "2")]
    num_partitions: usize,
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let counts = mini_examples::run_spark_wordcount(&cli.input, cli.num_partitions)?;
    let mut sorted: Vec<_> = counts.into_iter().collect();
    sorted.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    for (word, count) in &sorted {
        println!("{word}\t{count}");
    }
    Ok(())
}
