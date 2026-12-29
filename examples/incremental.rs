//! Compare two chunkers on the same sequence of edits to an existing file.
use chunkfs::bench::incremental::{measure, write_csv, IncrementalScenario};
use chunkfs::bench::Dataset;
use chunkfs::chunkers::{FSChunker, FastChunker};
use chunkfs::Chunker;
use std::io;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [source, steps, seed, percent, count] = args.as_slice() else {
        return Err(
            "usage: incremental <source> <steps> <seed> <edit-percent> <edit-count>".into(),
        );
    };
    let scenario = IncrementalScenario {
        steps: steps.parse()?,
        seed: seed.parse()?,
        edit_percentage: percent.parse()?,
        edit_count: count.parse()?,
    };
    let dir = tempfile::tempdir()?;
    let versions = scenario.generate(Dataset::new(source, "v0")?, dir.path())?;
    let mut fast = FastChunker::default();
    let mut fixed = FSChunker::new(16 * 1024);
    let mut rows = measure(&versions, "FastCDC", |data| {
        fast.chunk_data(data, Vec::new())
    })?;
    rows.extend(measure(&versions, "Fixed16K", |data| {
        fixed.chunk_data(data, Vec::new())
    })?);
    write_csv(io::stdout().lock(), &rows)?;
    Ok(())
}
