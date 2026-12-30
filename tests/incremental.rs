#![cfg(all(feature = "bench", feature = "chunkers"))]

use chunkfs::bench::generator::Edit;
use chunkfs::bench::incremental::{measure, write_csv, IncrementalScenario, Version};
use chunkfs::bench::Dataset;
use chunkfs::chunkers::FSChunker;
use chunkfs::{Chunk, Chunker};

#[test]
fn insertion_at_boundary_keeps_the_left_boundary_and_shifts_the_suffix() {
    let dir = tempfile::tempdir().unwrap();
    let mut versions = Vec::new();
    for (name, bytes, edits) in [
        ("v0", "aaaabbbbcccc", vec![]),
        (
            "v1",
            "aaaaXXbbbbcccc",
            vec![Edit {
                offset: 4,
                removed: 0,
                inserted: 2,
            }],
        ),
    ] {
        let path = dir.path().join(name);
        std::fs::write(&path, bytes).unwrap();
        versions.push(Version {
            dataset: Dataset::new(path.to_str().unwrap(), name).unwrap(),
            edits,
        });
    }
    let rows = measure(&versions, "test", |data| {
        let middle = data.len() - 8;
        vec![
            Chunk::new(0, 4),
            Chunk::new(4, middle),
            Chunk::new(4 + middle, 4),
        ]
    })
    .unwrap();
    let row = &rows[0];
    assert_eq!(row.boundary_match_absolute, Some(0.5));
    assert_eq!(row.boundary_match_absolute_outside_edits, Some(0.5));
    assert_eq!(row.boundary_match_adjusted, Some(1.0));
    assert_eq!(row.affected_bytes, 6);
    assert_eq!(row.change_amplification, Some(3.0));
}

#[test]
fn generated_chain_uses_actual_sizes_and_replays_identically() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("base");
    let bytes: Vec<u8> = (0..10003).map(|i| (i % 251) as u8).collect();
    std::fs::write(&source, &bytes).unwrap();
    let base = Dataset::new(source.to_str().unwrap(), "v0").unwrap();
    let scenario = IncrementalScenario {
        steps: 6,
        seed: 42,
        edit_count: 7,
        edit_percentage: 10,
    };
    let versions = scenario.generate(base.clone(), dir.path()).unwrap();
    let other = tempfile::tempdir().unwrap();
    let replay = scenario.generate(base, other.path()).unwrap();
    assert_eq!(versions.len(), 7);
    let mut size = bytes.len();
    let mut grew = false;
    let mut shrank = false;
    for (v, copy) in versions.iter().zip(&replay).skip(1) {
        assert_eq!(v.edits, copy.edits);
        assert_eq!(
            std::fs::read(&v.dataset.path).unwrap(),
            std::fs::read(&copy.dataset.path).unwrap()
        );
        assert_eq!(v.edits.len(), 7);
        let budget: usize = v.edits.iter().map(|e| e.inserted.max(e.removed)).sum();
        assert_eq!(budget, size / 10);
        let previous = size;
        for edit in &v.edits {
            size = size - edit.removed + edit.inserted;
        }
        assert_eq!(v.dataset.size, size);
        grew |= size > previous;
        shrank |= size < previous;
    }
    assert!(grew && shrank);
    let mut fixed = FSChunker::new(256);
    let rows = measure(&versions, "fixed,256", |data| {
        fixed.chunk_data(data, Vec::new())
    })
    .unwrap();
    assert_eq!(rows.len(), scenario.steps);
    let mut csv = Vec::new();
    write_csv(&mut csv, &rows).unwrap();
    let mut reader = csv::Reader::from_reader(csv.as_slice());
    for (i, record) in reader.records().enumerate() {
        let record = record.unwrap();
        assert_eq!(&record[0], "fixed,256");
        assert_eq!(record[1].parse::<usize>().unwrap(), i);
        assert_eq!(record[2].parse::<usize>().unwrap(), i + 1);
    }
}

#[test]
fn no_edits_and_no_internal_boundaries_have_undefined_ratios() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("base");
    std::fs::write(&source, b"abc").unwrap();
    let base = Dataset::new(source.to_str().unwrap(), "v0").unwrap();
    let scenario = IncrementalScenario {
        steps: 1,
        seed: 0,
        edit_count: 1,
        edit_percentage: 0,
    };
    let versions = scenario.generate(base, dir.path()).unwrap();
    let mut fixed = FSChunker::new(4);
    let rows = measure(&versions, "fixed", |data| {
        fixed.chunk_data(data, Vec::new())
    })
    .unwrap();
    assert_eq!(rows[0].boundary_match_absolute, None);
    assert_eq!(rows[0].boundary_match_absolute_outside_edits, None);
    assert_eq!(rows[0].boundary_match_adjusted, None);
    assert_eq!(rows[0].affected_bytes, 0);
    assert_eq!(rows[0].change_amplification, None);
}
