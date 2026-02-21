use clap::Parser;
use std::path::PathBuf;

#[derive(Parser)]
#[command(name = "mapreduce_wordcount")]
#[command(about = "Run MapReduce word count")]
struct Cli {
    #[arg(long, required = true, num_args = 1..)]
    input: Vec<PathBuf>,
    #[arg(long, default_value = "1")]
    num_reduce: u32,
    #[arg(long, default_value = "output")]
    output_dir: PathBuf,
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    std::fs::create_dir_all(&cli.output_dir)?;
    let counts = mini_examples::run_mapreduce_wordcount(cli.input, cli.num_reduce, &cli.output_dir)?;
    let mut sorted: Vec<_> = counts.into_iter().collect();
    sorted.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    for (word, count) in &sorted {
        println!("{word}\t{count}");
    }
    Ok(())
}
