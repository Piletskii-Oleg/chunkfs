//! Reproducible, chunking-only comparison with a jump/mask sweep and CSV output.
use std::collections::HashSet;
use std::hint::black_box;
use std::io;
use std::path::Path;
use std::time::Instant;

use chunkfs::bench::generator::{DatasetGenerator, DatasetKind, SeededGenerator, SeededParameters};
use chunkfs::chunkers::{
    ChunkerConfig, FastChunker, QuickCdcConfig, QuickCdcStats, QuickChunker, RabinChunker,
    SizeParams,
};
use chunkfs::{Chunker, KB};
use serde::Serialize;

#[path = "support/gear.rs"]
mod gear;

#[derive(Serialize)]
struct Row {
    dataset: String,
    algorithm: String,
    seed: u64,
    bytes: usize,
    min_size: usize,
    target_avg: usize,
    max_size: usize,
    skip_bytes: Option<usize>,
    normalization_bits: Option<u8>,
    duplicate_jumps: Option<bool>,
    samples: usize,
    median_seconds: f64,
    mib_per_second: f64,
    chunk_count: usize,
    min_chunk: usize,
    max_chunk: usize,
    mean_chunk: f64,
    sd_chunk: f64,
    dedup_ratio: f64,
    skipped_fraction: Option<f64>,
    learned_jumps: Option<u64>,
}

struct Case<'a> {
    dataset: &'a str,
    data: &'a [u8],
    sizes: SizeParams,
    seed: u64,
    samples: usize,
}

fn measure<C: Chunker>(
    case: &Case<'_>,
    name: &str,
    factory: impl Fn() -> C,
    config: Option<&QuickCdcConfig>,
    stats: impl Fn(&C) -> Option<QuickCdcStats>,
) -> Row {
    let mut times = Vec::new();
    let mut chunks = Vec::new();
    let mut counters = None;
    for _ in 0..case.samples {
        let mut chunker = factory();
        let empty = Vec::with_capacity(chunker.estimate_chunk_count(case.data));
        let start = Instant::now();
        let current = black_box(chunker.chunk_data(black_box(case.data), empty));
        times.push(start.elapsed().as_secs_f64());
        if !chunks.is_empty() {
            assert_eq!(current, chunks, "nondeterministic boundaries");
        }
        chunks = current;
        counters = stats(&chunker);
    }
    times.sort_by(f64::total_cmp);
    let median = times[times.len() / 2];
    let mut position = 0;
    let mut unique = HashSet::new();
    let mut unique_bytes = 0;
    for (index, chunk) in chunks.iter().enumerate() {
        assert_eq!(chunk.offset(), position);
        assert!(chunk.length() > 0 && chunk.length() <= case.sizes.max);
        if index + 1 < chunks.len() {
            assert!(chunk.length() >= case.sizes.min);
        }
        position += chunk.length();
        if unique.insert(&case.data[chunk.range()]) {
            unique_bytes += chunk.length();
        }
    }
    assert_eq!(position, case.data.len());
    let mean = case.data.len() as f64 / chunks.len() as f64;
    let variance = chunks
        .iter()
        .map(|chunk| (chunk.length() as f64 - mean).powi(2))
        .sum::<f64>()
        / chunks.len() as f64;
    Row {
        dataset: case.dataset.to_owned(),
        algorithm: name.to_owned(),
        seed: case.seed,
        bytes: case.data.len(),
        min_size: case.sizes.min,
        target_avg: case.sizes.avg,
        max_size: case.sizes.max,
        skip_bytes: config.map(|c| c.skip_bytes),
        normalization_bits: config.map(|c| c.normalization_bits),
        duplicate_jumps: config.map(|c| c.duplicate_jumps),
        samples: case.samples,
        median_seconds: median,
        mib_per_second: case.data.len() as f64 / (1024.0 * 1024.0) / median,
        chunk_count: chunks.len(),
        min_chunk: chunks.iter().map(|c| c.length()).min().unwrap_or(0),
        max_chunk: chunks.iter().map(|c| c.length()).max().unwrap_or(0),
        mean_chunk: mean,
        sd_chunk: variance.sqrt(),
        dedup_ratio: case.data.len() as f64 / unique_bytes as f64,
        skipped_fraction: counters.map(|s| s.skipped_bytes() as f64 / s.input_bytes as f64),
        learned_jumps: counters.map(|s| s.duplicate_jumps),
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.len() != 5 {
        return Err(
            "usage: quickcdc-compare <csv> <synthetic-bytes> <seed> <samples> <real-file>".into(),
        );
    }
    let size: usize = args[1].parse()?;
    let seed: u64 = args[2].parse()?;
    let samples: usize = args[3].parse()?;
    let source = Path::new(&args[4]);
    let real = std::fs::read(source)?;
    if size == 0 || samples == 0 || real.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "inputs and sample count must be nonempty",
        )
        .into());
    }
    let dir = tempfile::tempdir()?;
    let mut datasets = Vec::new();
    for (name, kind, bytes) in [
        ("random", DatasetKind::Random, size),
        ("repetitive", DatasetKind::Repetitive, size),
        (
            "incremental",
            DatasetKind::Incremental {
                source: source.to_path_buf(),
                edit_percentage: 1,
            },
            size.min(real.len()),
        ),
    ] {
        let mut params = SeededParameters::new(dir.path().join(name), bytes, kind);
        params.dedup_percentage = if name == "incremental" { 0 } else { 50 };
        params.block_size = 16 * KB;
        let dataset = SeededGenerator::new(seed).generate(params)?;
        let edited = std::fs::read(dataset.path)?;
        let data = if name == "incremental" {
            let mut versions = real[..bytes].to_vec();
            versions.extend_from_slice(&edited);
            versions
        } else {
            edited
        };
        datasets.push((name, data));
    }
    datasets.push(("real", real));
    let output = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&args[0])?;
    let mut writer = csv::Writer::from_writer(output);
    let mut rows = 0;
    for (name, data) in &datasets {
        for avg in [4 * KB, 8 * KB, 16 * KB, 64 * KB] {
            let sizes = SizeParams {
                min: avg / 4,
                avg,
                max: avg * 8,
            };
            let case = Case {
                dataset: name,
                data,
                sizes,
                seed,
                samples,
            };
            for row in [
                measure(
                    &case,
                    "FastCDC-v2020",
                    || FastChunker::new(sizes),
                    None,
                    |_| None,
                ),
                measure(
                    &case,
                    "Rabin-cdc-chunkers",
                    || RabinChunker::new(sizes),
                    None,
                    |_| None,
                ),
                measure(
                    &case,
                    "Gear-reference",
                    || gear::GearReference::new(sizes),
                    None,
                    |_| None,
                ),
            ] {
                writer.serialize(row)?;
                rows += 1;
            }
            let quick_sizes = ChunkerConfig::try_from(sizes).expect("sweep sizes are ordered");
            let mut reference = QuickCdcConfig::new(quick_sizes);
            reference.skip_bytes = 0;
            reference.duplicate_jumps = false;
            writer.serialize(measure(
                &case,
                "QuickCDC-no-jumps",
                || QuickChunker::new(reference.clone()).unwrap(),
                Some(&reference),
                |c| Some(c.stats()),
            ))?;
            rows += 1;
            for skip in [0, sizes.min / 2, sizes.min] {
                for normalization in [0, 1, 2] {
                    let mut cfg = QuickCdcConfig::new(quick_sizes);
                    cfg.skip_bytes = skip;
                    cfg.normalization_bits = normalization;
                    writer.serialize(measure(
                        &case,
                        "QuickCDC",
                        || QuickChunker::new(cfg.clone()).unwrap(),
                        Some(&cfg),
                        |c| Some(c.stats()),
                    ))?;
                    rows += 1;
                }
            }
        }
    }
    writer.flush()?;
    eprintln!(
        "wrote {rows} rows to {} (cold history, {samples} samples per row)",
        args[0]
    );
    Ok(())
}
