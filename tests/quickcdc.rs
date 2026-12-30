#![cfg(feature = "chunkers")]

use chunkfs::chunkers::{ChunkerConfig, QuickCdcConfig, QuickChunker};
use chunkfs::{Chunk, Chunker};
use rand::{RngCore, SeedableRng};

fn sizes(min: usize, avg: usize, max: usize) -> ChunkerConfig {
    ChunkerConfig::new(min, avg, max).unwrap()
}

fn config() -> QuickCdcConfig {
    QuickCdcConfig::new(sizes(64, 256, 1024))
}

fn random(size: usize, seed: u64) -> Vec<u8> {
    let mut bytes = vec![0; size];
    rand::rngs::StdRng::seed_from_u64(seed).fill_bytes(&mut bytes);
    bytes
}

fn assert_coverage(data: &[u8], chunks: &[Chunk], cfg: &QuickCdcConfig) {
    let mut offset = 0;
    for (index, chunk) in chunks.iter().enumerate() {
        assert_eq!(chunk.offset(), offset);
        assert!(chunk.length() > 0);
        assert!(chunk.length() <= cfg.sizes.max());
        if index + 1 < chunks.len() {
            assert!(chunk.length() >= cfg.sizes.min());
        }
        offset += chunk.length();
    }
    assert_eq!(offset, data.len());
}

fn reference(data: &[u8], cfg: &QuickCdcConfig) -> Vec<Chunk> {
    const POLY: u64 = 0x3da3358b4dc173;
    let bits = usize::BITS - (cfg.sizes.avg() - 1).leading_zeros();
    let mut result = Vec::new();
    let mut offset = 0;
    while offset < data.len() {
        let limit = cfg.sizes.max().min(data.len() - offset);
        let mut cut = limit;
        for len in cfg.sizes.min()..=limit {
            let mut fp = 0u64;
            for &byte in &data[(offset + len).saturating_sub(48).max(offset)..offset + len] {
                for bit in (0..8).rev() {
                    fp = (fp << 1) | u64::from((byte >> bit) & 1);
                    if fp & (1 << 53) != 0 {
                        fp ^= POLY;
                    }
                }
            }
            let mask_bits = if len <= cfg.sizes.avg() {
                bits + u32::from(cfg.normalization_bits)
            } else {
                bits.saturating_sub(u32::from(cfg.normalization_bits))
            };
            if fp & ((1u64 << mask_bits) - 1) == 0 {
                cut = len;
                break;
            }
        }
        result.push(Chunk::new(offset, cut));
        offset += cut;
    }
    result
}

#[test]
fn disabling_jumps_matches_independent_bitwise_bsw_for_plain_and_normalized_masks() {
    for normalization in [0, 1, 2] {
        for seed in 0..3 {
            let data = random(4096, seed);
            let mut cfg = config();
            cfg.skip_bytes = 0;
            cfg.duplicate_jumps = false;
            cfg.normalization_bits = normalization;
            let expected = reference(&data, &cfg);
            let mut chunker = QuickChunker::new(cfg).unwrap();
            assert_eq!(chunker.chunk_data(&data, vec![]), expected);
            assert_eq!(chunker.stats().scanned_bytes as usize, data.len());
        }
    }
}

#[test]
fn minimum_skipping_preserves_the_reference_boundaries() {
    for min in [3, 32, 48, 64, 256] {
        let data = random(8192, min as u64);
        let mut cfg = config();
        cfg.sizes = sizes(min, 256, 1024);
        cfg.skip_bytes = min;
        cfg.duplicate_jumps = false;
        let expected = reference(&data, &cfg);
        let mut chunker = QuickChunker::new(cfg).unwrap();
        assert_eq!(chunker.chunk_data(&data, vec![]), expected);
        if min > 48 {
            assert!(chunker.stats().skipped_bytes() > 0);
        }
    }
}

#[test]
fn all_inputs_are_covered_and_only_final_tails_may_be_smaller_than_minimum() {
    let mut inputs = vec![
        vec![],
        vec![0],
        vec![0; 8193],
        vec![255; 8193],
        random(65537, 42),
    ];
    inputs.push(random(128, 9).repeat(256));
    for data in inputs {
        let cfg = config();
        let mut chunker = QuickChunker::new(cfg.clone()).unwrap();
        let chunks = chunker.chunk_data(&data, vec![]);
        assert_coverage(&data, &chunks, &cfg);
        let stats = chunker.stats();
        assert_eq!(stats.input_bytes, data.len() as u64);
        assert!(stats.scanned_bytes + stats.jumped_bytes <= stats.input_bytes);
    }
}

#[test]
fn learned_front_and_end_features_skip_repeated_chunks_and_history_is_bounded() {
    let mut cfg = config();
    cfg.sizes = sizes(128, 128, 128);
    cfg.skip_bytes = 128;
    let data = random(128, 10).repeat(8);
    let mut chunker = QuickChunker::new(cfg.clone()).unwrap();
    let chunks = chunker.chunk_data(&data, vec![]);
    assert_coverage(&data, &chunks, &cfg);
    assert!(chunker.stats().duplicate_jumps >= 6);
    assert!(chunker.stats().jumped_bytes >= 6 * 128);
    chunker.reset_stats();
    assert_eq!(chunker.stats(), Default::default());
    chunker.chunk_data(&data[..256], vec![]);
    assert!(chunker.stats().duplicate_jumps > 0);
    chunker.clear_history();
    chunker.reset_stats();
    chunker.chunk_data(&data[..128], vec![]);
    assert_eq!(chunker.stats().duplicate_jumps, 0);
    cfg.index_capacity = 1;
    let mut bounded = QuickChunker::new(cfg).unwrap();
    bounded.chunk_data(&random(16384, 99), vec![]);
    assert!(bounded.stats().index_resets > 0);
}

#[test]
fn tiny_valid_sizes_and_short_inputs_do_not_require_three_byte_features() {
    for min in [1, 2] {
        let cfg = QuickCdcConfig::new(sizes(min, min * 2, min * 4));
        let data = random(31, 7);
        let chunks = QuickChunker::new(cfg.clone())
            .unwrap()
            .chunk_data(&data, vec![]);
        assert_coverage(&data, &chunks, &cfg);
    }
}

#[test]
fn unavailable_predicted_end_defers_all_bytes_instead_of_committing_an_earlier_cut() {
    let cfg = config();
    let training = random(8192, 42);
    let mut trained = QuickChunker::new(cfg.clone()).unwrap();
    let chunks = trained.chunk_data(&training, vec![]);
    let first = chunks[0];
    assert!(
        first.length() > 130,
        "fixture must have a sufficiently long first chunk"
    );
    let mut data = vec![0; first.length() + 64];
    data[..3].copy_from_slice(&training[..3]);
    data[first.length() - 3..first.length()]
        .copy_from_slice(&training[first.length() - 3..first.length()]);
    let partial = &data[..first.length() - 1];
    assert!(reference(partial, &cfg).len() > 1);
    let mut full = QuickChunker::new(cfg).unwrap();
    full.chunk_data(&training, vec![]);
    let expected = full.chunk_data(&data, vec![]);
    assert_eq!(expected[0].length(), first.length());
    assert_eq!(
        trained.chunk_data(partial, vec![]),
        vec![Chunk::new(0, partial.len())]
    );
    assert_eq!(trained.chunk_data(&data, vec![]), expected);
}

fn segmented(data: &[u8], cfg: QuickCdcConfig, segment_size: usize) -> Vec<Chunk> {
    let mut chunker = QuickChunker::new(cfg).unwrap();
    let mut result = Vec::new();
    let mut pending = Vec::new();
    let mut committed = 0;
    for segment in data.chunks(segment_size) {
        pending.extend_from_slice(segment);
        let mut chunks = chunker.chunk_data(&pending, vec![]);
        let tail = chunks.pop().unwrap();
        for chunk in chunks {
            result.push(Chunk::new(committed + chunk.offset(), chunk.length()));
        }
        committed += tail.offset();
        pending = pending[tail.range()].to_vec();
    }
    if !pending.is_empty() {
        result.push(Chunk::new(committed, pending.len()));
    }
    result
}

#[test]
fn segmented_buffers_match_whole_input_with_random_repeated_and_low_entropy_data() {
    for data in [random(8193, 42), random(1024, 7).repeat(8), vec![0; 8193]] {
        for capacity in [1, 65536] {
            let mut cfg = config();
            cfg.index_capacity = capacity;
            let expected = QuickChunker::new(cfg.clone())
                .unwrap()
                .chunk_data(&data, vec![]);
            for segment in [1, 3, 47, 64, 127, 1024, 4096] {
                assert_eq!(
                    segmented(&data, cfg.clone(), segment),
                    expected,
                    "segment={segment}, capacity={capacity}"
                );
            }
        }
    }
}

#[test]
fn config_round_trips_and_invalid_values_are_rejected_before_chunking() {
    let cfg = config();
    let json = serde_json::to_string(&cfg).unwrap();
    let value = serde_json::to_value(&cfg).unwrap();
    assert_eq!(
        value["sizes"],
        serde_json::json!({"min": 64, "avg": 256, "max": 1024})
    );
    assert_eq!(serde_json::from_str::<QuickCdcConfig>(&json).unwrap(), cfg);
    let mut cases = Vec::new();
    for change in 0..6 {
        let mut cfg = cfg.clone();
        match change {
            0 => cfg.skip_bytes = cfg.sizes.min() + 1,
            1 => cfg.normalization_bits = 255,
            2 => cfg.feature_bytes = 0,
            3 => cfg.feature_bytes = 9,
            4 => {
                cfg = QuickCdcConfig::new(ChunkerConfig::new(2, 256, 1024).unwrap());
                cfg.feature_bytes = 3;
            }
            _ => cfg.index_capacity = 0,
        }
        cases.push(cfg);
    }
    for cfg in cases {
        assert!(QuickChunker::new(cfg).is_err());
    }
    for (min, message) in [
        (0, "min must be greater than 0"),
        (512, "min 512 > avg 256"),
        (-1, ""),
    ] {
        let mut invalid = value.clone();
        invalid["sizes"]["min"] = min.into();
        let error = serde_json::from_value::<QuickCdcConfig>(invalid).unwrap_err();
        assert!(error.to_string().contains(message), "{error}");
    }
}

#[test]
#[cfg(feature = "hashers")]
fn filesystem_round_trip_keeps_tail_across_megabyte_segments() {
    use chunkfs::hashers::Sha256Hasher;
    use chunkfs::{create_cdc_filesystem, MB};
    use std::collections::HashMap;

    let data = random(MB + 17, 7).repeat(2);
    let mut fs = create_cdc_filesystem(HashMap::new(), Sha256Hasher::default());
    let mut file = fs.create_file("quickcdc", QuickChunker::default()).unwrap();
    fs.write_from_stream(&mut file, data.as_slice()).unwrap();
    fs.close_file(file).unwrap();
    let file = fs.open_file_readonly("quickcdc").unwrap();
    assert_eq!(fs.read_file_complete(&file).unwrap(), data);
}
