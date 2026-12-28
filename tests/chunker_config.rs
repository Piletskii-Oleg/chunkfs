#![cfg(all(feature = "chunkers", feature = "bench"))]

use chunkfs::bench::generator::{DatasetGenerator, DatasetKind, SeededGenerator, SeededParameters};
use chunkfs::chunkers::{ChunkerConfig, FastChunker, LeapChunker, RabinChunker, SizeParams};
use chunkfs::Chunker;

type MakeChunker = fn(SizeParams) -> Box<dyn Chunker>;

fn dataset() -> Vec<u8> {
    let dir = tempfile::tempdir().unwrap();
    let params = SeededParameters::new(dir.path().join("random"), 1024 * 1024, DatasetKind::Random);
    let dataset = SeededGenerator::new(42).generate(params).unwrap();
    std::fs::read(dataset.path).unwrap()
}

#[test]
fn serde_round_trip_keeps_the_config_and_chunk_boundaries() {
    let data = dataset();
    let literal = SizeParams {
        min: 2048,
        avg: 8192,
        max: 65536,
    };
    let config = ChunkerConfig::new(2048, 8192, 65536).unwrap();
    let json = serde_json::to_string(&config).unwrap();
    let read: ChunkerConfig = serde_json::from_str(&json).unwrap();
    assert_eq!(read, config);

    let chunkers: [(&str, MakeChunker); 3] = [
        ("rabin", |sizes| Box::new(RabinChunker::new(sizes))),
        ("fast", |sizes| Box::new(FastChunker::new(sizes))),
        ("leap", |sizes| Box::new(LeapChunker::new(sizes))),
    ];
    for (name, chunker) in chunkers {
        let expected = chunker(literal).chunk_data(&data, vec![]);
        assert!(expected.len() > 1, "{name}");
        for sizes in [config, read] {
            let chunks = chunker(SizeParams::from(sizes)).chunk_data(&data, vec![]);
            assert_eq!(chunks, expected, "{name}");
        }
    }
}
