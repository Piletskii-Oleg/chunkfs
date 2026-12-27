//! Generate a reproducible dataset: path, bytes, seed, kind, duplicate-block percentage, [source [edit-count]].
use std::io;
use std::path::PathBuf;

use chunkfs::bench::generator::{DatasetGenerator, DatasetKind, SeededGenerator, SeededParameters};

fn main() -> io::Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if !(5..=7).contains(&args.len()) {
        return Err(io::Error::new(io::ErrorKind::InvalidInput,
            "usage: generate-seeded <output> <bytes> <seed> <random|repetitive|incremental> <dedup-percent> [source [edit-count]]"));
    }
    let invalid = |e| io::Error::new(io::ErrorKind::InvalidInput, e);
    let size = args[1].parse::<usize>().map_err(invalid)?;
    let seed = args[2].parse::<u64>().map_err(invalid)?;
    let kind = match args[3].as_str() {
        "random" => DatasetKind::Random,
        "repetitive" => DatasetKind::Repetitive,
        "incremental" if args.len() >= 6 => DatasetKind::Incremental {
            source: PathBuf::from(&args[5]),
            edit_percentage: 1,
        },
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "unknown kind or missing incremental source",
            ))
        }
    };
    let mut params = SeededParameters::new(&args[0], size, kind);
    if let Some(count) = args.get(6) {
        params.edit_count = count.parse().map_err(invalid)?;
    }
    params.dedup_percentage = args[4].parse::<u8>().map_err(invalid)?;
    let dataset = SeededGenerator::new(seed).generate(params)?;
    println!("{}: {} bytes, seed={seed}", dataset.path, dataset.size);
    Ok(())
}
