#![cfg(feature = "bench")]

use std::collections::{HashMap, HashSet};
use std::io;

use chunkfs::bench::generator::{DatasetGenerator, DatasetKind, SeededGenerator, SeededParameters};

#[test]
fn same_seed_and_parameters_reproduce_every_mode_independently_of_paths_and_calls() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    let original: Vec<u8> = (0..10003).map(|i| (i % 251) as u8).collect();
    std::fs::write(&source, &original).unwrap();
    for (index, kind) in [
        DatasetKind::Random,
        DatasetKind::Repetitive,
        DatasetKind::Incremental {
            source: source.clone(),
            edit_percentage: 7,
        },
    ]
    .into_iter()
    .enumerate()
    {
        let generate = |name, seed| {
            let mut params =
                SeededParameters::new(dir.path().join(name), original.len(), kind.clone());
            params.dedup_percentage = 37;
            params.block_size = 512;
            let dataset = SeededGenerator::new(seed).generate(params).unwrap();
            assert_eq!(
                dataset.size,
                std::fs::metadata(&dataset.path).unwrap().len() as usize
            );
            std::fs::read(dataset.path).unwrap()
        };
        let a = generate(format!("{index}-a"), 42);
        let different = generate(format!("{index}-different"), 43);
        let b = generate(format!("{index}-b"), 42);
        assert_eq!(a, b);
        assert_ne!(a, different);
    }
    assert_eq!(std::fs::read(source).unwrap(), original);
}

#[test]
fn exact_sizes_include_empty_short_and_partial_blocks() {
    let dir = tempfile::tempdir().unwrap();
    for size in [0, 1, 63, 64, 4095, 4096, 4097, 10003] {
        for (index, kind) in [DatasetKind::Random, DatasetKind::Repetitive]
            .into_iter()
            .enumerate()
        {
            let mut params =
                SeededParameters::new(dir.path().join(format!("{size}-{index}")), size, kind);
            params.dedup_percentage = 100;
            let dataset = SeededGenerator::new(1).generate(params).unwrap();
            assert_eq!(dataset.size, size);
            assert_eq!(std::fs::read(dataset.path).unwrap().len(), size);
        }
    }
}

#[test]
fn duplication_percentage_controls_the_exact_number_of_intentionally_reused_blocks() {
    let dir = tempfile::tempdir().unwrap();
    for percentage in [0, 1, 37, 99, 100] {
        let mut params = SeededParameters::new(
            dir.path().join(format!("p{percentage}")),
            101 * 256,
            DatasetKind::Random,
        );
        params.block_size = 256;
        params.dedup_percentage = percentage;
        let dataset = SeededGenerator::new(42).generate(params).unwrap();
        let bytes = std::fs::read(dataset.path).unwrap();
        let chunks: Vec<_> = bytes.chunks(256).collect();
        let distinct: HashSet<_> = chunks.iter().copied().collect();
        assert_eq!(chunks.len() - distinct.len(), usize::from(percentage));
    }
}

#[test]
fn duplicate_blocks_reuse_multiple_previous_contents() {
    let dir = tempfile::tempdir().unwrap();
    let mut params = SeededParameters::new(
        dir.path().join("distributed-duplicates"),
        256 * 16 * 1024,
        DatasetKind::Random,
    );
    params.block_size = 16 * 1024;
    params.dedup_percentage = 50;
    let dataset = SeededGenerator::new(42).generate(params).unwrap();
    let bytes = std::fs::read(dataset.path).unwrap();
    let mut counts = HashMap::new();
    for block in bytes.chunks(16 * 1024) {
        *counts.entry(block).or_insert(0) += 1;
    }
    assert_eq!(counts.len(), 129);
    assert!(counts.values().filter(|&&count| count > 1).count() > 1);
}

#[test]
fn duplicate_partial_tail_copies_the_prefix_of_a_previous_block() {
    let dir = tempfile::tempdir().unwrap();
    let mut params = SeededParameters::new(
        dir.path().join("partial-duplicate"),
        17 * 256 + 37,
        DatasetKind::Random,
    );
    params.block_size = 256;
    params.dedup_percentage = 100;
    let dataset = SeededGenerator::new(42).generate(params).unwrap();
    let bytes = std::fs::read(dataset.path).unwrap();
    for block in bytes.chunks(256) {
        assert_eq!(block, &bytes[..block.len()]);
    }
}

#[test]
fn repetitive_mode_repeats_a_motif_inside_each_block() {
    let dir = tempfile::tempdir().unwrap();
    let dataset = SeededGenerator::new(13)
        .generate(SeededParameters::new(
            dir.path().join("repetitive"),
            8192,
            DatasetKind::Repetitive,
        ))
        .unwrap();
    let bytes = std::fs::read(dataset.path).unwrap();
    for block in bytes.chunks(4096) {
        for (i, &byte) in block.iter().enumerate() {
            assert_eq!(byte, block[i % 64]);
        }
    }
    assert_ne!(&bytes[..4096], &bytes[4096..]);
}

#[test]
fn incremental_edits_shift_the_entire_suffix_across_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    let data: Vec<u8> = (0..=200).collect();
    std::fs::write(&source, &data).unwrap();
    let mut lengths = HashSet::new();
    for seed in 0..32 {
        let mut params = SeededParameters::new(
            dir.path().join(format!("edited-{seed}")),
            200,
            DatasetKind::Incremental {
                source: source.clone(),
                edit_percentage: 10,
            },
        );
        params.block_size = 7;
        let dataset = SeededGenerator::new(seed).generate(params).unwrap();
        let output = std::fs::read(dataset.path).unwrap();
        assert_eq!(dataset.size, output.len());
        lengths.insert(output.len());
        // Exactly one 20-byte edit to the requested 200-byte prefix.
        assert!((0..=180).any(|pos| {
            let suffix = match output.len() {
                220 => &data[pos..200],
                180 | 200 => &data[pos + 20..200],
                _ => return false,
            };
            output[..pos] == data[..pos]
                && output.ends_with(suffix)
                && (output.len() != 200 || output[pos..pos + 20] != data[pos..pos + 20])
        }));
    }
    assert_eq!(lengths, HashSet::from([180, 200, 220]));
    assert_eq!(std::fs::read(source).unwrap(), data);
}

#[test]
fn incremental_edits_are_independent_of_block_size() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    let data: Vec<u8> = (0..10003).map(|i| (i % 251) as u8).collect();
    std::fs::write(&source, &data).unwrap();
    let generate = |block_size, edit_count, edit_percentage| {
        let mut params = SeededParameters::new(
            dir.path()
                .join(format!("{block_size}-{edit_count}-{edit_percentage}")),
            data.len(),
            DatasetKind::Incremental {
                source: source.clone(),
                edit_percentage,
            },
        );
        params.block_size = block_size;
        params.edit_count = edit_count;
        let dataset = SeededGenerator::new(42).generate(params).unwrap();
        std::fs::read(dataset.path).unwrap()
    };
    assert_eq!(generate(7, 0, 10), data);
    assert_eq!(generate(4096, 3, 0), data);
    for percent in [1, 10, 100] {
        let expected = generate(16384, 7, percent);
        assert_ne!(expected, data);
        assert_eq!(generate(13, 7, percent), expected);
        assert_eq!(generate(4096, 7, percent), expected);
    }
}

#[test]
fn reported_edits_describe_the_transition_in_source_coordinates() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    let data: Vec<u8> = (0..10003).map(|i| (i % 251) as u8).collect();
    std::fs::write(&source, &data).unwrap();
    let mut params = SeededParameters::new(
        dir.path().join("edited"),
        data.len(),
        DatasetKind::Incremental {
            source,
            edit_percentage: 10,
        },
    );
    params.edit_count = 20;
    params.block_size = 13;
    let generator = SeededGenerator::new(42);
    let (dataset, edits) = generator.generate_with_edits(params.clone()).unwrap();
    let output = std::fs::read(dataset.path).unwrap();
    assert_eq!(edits.len(), params.edit_count);
    assert!(edits.iter().any(|e| e.removed == 0));
    assert!(edits.iter().any(|e| e.inserted == 0));
    assert!(edits.iter().any(|e| e.removed == e.inserted));

    let mut old = 0;
    let mut new = 0;
    for edit in edits {
        let unchanged = edit.offset - old;
        assert_eq!(&data[old..edit.offset], &output[new..new + unchanged]);
        new += unchanged;
        assert_eq!(edit.removed.max(edit.inserted), 50);
        if edit.removed == edit.inserted {
            assert_ne!(
                &data[edit.offset..edit.offset + edit.removed],
                &output[new..new + edit.inserted]
            );
        }
        old = edit.offset + edit.removed;
        new += edit.inserted;
    }
    assert_eq!(&data[old..], &output[new..]);

    params.path = dir.path().join("plain");
    let plain = generator.generate(params).unwrap();
    assert_eq!(std::fs::read(plain.path).unwrap(), output);
}

#[test]
fn invalid_parameters_and_short_sources_do_not_create_output() {
    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().join("output");
    let source = dir.path().join("source");
    std::fs::write(&source, [1, 2, 3]).unwrap();
    let mut invalid = Vec::new();
    let mut params = SeededParameters::new(&output, 100, DatasetKind::Random);
    params.block_size = 0;
    invalid.push(params);
    let mut params = SeededParameters::new(&output, 100, DatasetKind::Random);
    params.dedup_percentage = 101;
    invalid.push(params);
    invalid.push(SeededParameters::new(
        &output,
        100,
        DatasetKind::Incremental {
            source: source.clone(),
            edit_percentage: 0,
        },
    ));
    invalid.push(SeededParameters::new(
        &output,
        3,
        DatasetKind::Incremental {
            source,
            edit_percentage: 101,
        },
    ));
    let mut too_many = SeededParameters::new(
        &output,
        3,
        DatasetKind::Incremental {
            source: dir.path().join("source"),
            edit_percentage: 1,
        },
    );
    too_many.edit_count = 2;
    invalid.push(too_many);
    for params in invalid {
        assert_eq!(
            SeededGenerator::new(0).generate(params).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert!(!output.exists());
    }
}

#[test]
fn existing_outputs_and_source_aliases_are_never_overwritten() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    let data = vec![0x83; 4096];
    std::fs::write(&source, &data).unwrap();
    let alias = dir.path().join("alias");
    std::fs::hard_link(&source, &alias).unwrap();
    for path in [&source, &alias] {
        let params = SeededParameters::new(
            path,
            data.len(),
            DatasetKind::Incremental {
                source: source.clone(),
                edit_percentage: 100,
            },
        );
        assert_eq!(
            SeededGenerator::new(0).generate(params).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(std::fs::read(&source).unwrap(), data);
    }
}

#[test]
#[cfg(all(feature = "chunkers", feature = "hashers"))]
fn generated_datasets_work_with_the_existing_measurement_fixture() {
    use chunkfs::bench::CDCFixture;
    use chunkfs::chunkers::FSChunker;
    use chunkfs::hashers::Sha256Hasher;
    use std::collections::HashMap;

    let dir = tempfile::tempdir().unwrap();
    let dataset = SeededGenerator::new(42)
        .generate(SeededParameters::new(
            dir.path().join("fixture-input"),
            65536 + 17,
            DatasetKind::Random,
        ))
        .unwrap();
    let mut fixture = CDCFixture::new(HashMap::new(), Sha256Hasher::default());
    fixture.measure(&dataset, FSChunker::new(4096)).unwrap();
}
