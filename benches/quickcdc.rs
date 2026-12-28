use chunkfs::bench::generator::{DatasetGenerator, DatasetKind, SeededGenerator, SeededParameters};
use chunkfs::chunkers::{
    ChunkerConfig, FastChunker, QuickCdcConfig, QuickChunker, RabinChunker, SizeParams,
};
use chunkfs::{Chunker, MB};
use criterion::{criterion_group, criterion_main, BatchSize, Criterion, Throughput};

#[path = "../examples/support/gear.rs"]
mod gear;

fn bench<C: Chunker>(
    group: &mut criterion::BenchmarkGroup<'_, criterion::measurement::WallTime>,
    name: &str,
    data: &[u8],
    factory: impl Fn() -> C,
) {
    group.bench_function(name, |b| {
        b.iter_batched(
            || {
                let chunker = factory();
                let empty = Vec::with_capacity(chunker.estimate_chunk_count(data));
                (chunker, empty)
            },
            |(mut chunker, empty)| {
                std::hint::black_box(chunker.chunk_data(std::hint::black_box(data), empty))
            },
            BatchSize::PerIteration,
        )
    });
}

fn compare(c: &mut Criterion) {
    let dir = tempfile::tempdir().unwrap();
    let mut params = SeededParameters::new(dir.path().join("random"), 4 * MB, DatasetKind::Random);
    params.dedup_percentage = 50;
    params.block_size = 16 * 1024;
    let dataset = SeededGenerator::new(42).generate(params).unwrap();
    let data = std::fs::read(dataset.path).unwrap();
    let sizes = SizeParams {
        min: 2048,
        avg: 8192,
        max: 65536,
    };
    let mut group = c.benchmark_group("chunking-only");
    group.throughput(Throughput::Bytes(data.len() as u64));
    bench(&mut group, "FastCDC", &data, || FastChunker::new(sizes));
    bench(&mut group, "Rabin", &data, || RabinChunker::new(sizes));
    bench(&mut group, "Gear-reference", &data, || {
        gear::GearReference::new(sizes)
    });
    bench(&mut group, "QuickCDC", &data, || {
        let sizes = ChunkerConfig::try_from(sizes).unwrap();
        QuickChunker::new(QuickCdcConfig::new(sizes)).unwrap()
    });
    group.finish();
}

criterion_group!(benches, compare);
criterion_main!(benches);
