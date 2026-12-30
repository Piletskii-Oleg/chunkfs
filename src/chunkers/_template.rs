//! Template for a new chunker module.
//!
//! Copy this file to `src/chunkers/<name>.rs` (e.g. `gear.rs`), rename
//! `TemplateChunker` to `<Name>Chunker`, follow the `TODO` markers and delete
//! them once the step is done. Then wire the module up in
//! `src/chunkers/mod.rs`: add `mod <name>;` and
//! `pub use <name>::<Name>Chunker;` — **without** any `#[cfg(test)]` gate
//! (that gate keeps only this template itself out of release builds).
//! Until the module is wired up it is not compiled at all, so its errors
//! stay invisible.
//! A real chunker built from this template is `src/chunkers/gear.rs`
//! (Gear CDC, Xia et al., 2014), added in PR #36 (issue #20).
//!
//! # Pitfalls (read before implementing!)
//!
//! 1. **Empty buffer.** `chunk_data(&[], empty)` must return an *empty* vector
//!    (or the given `empty` vector unchanged) — that is the `Chunker`
//!    contract: empty input yields no chunks. A chunk with length 0 does not
//!    break `StorageWriter::write` (storage would carry it as `rest`), but a
//!    panic on `data.first()` crashes the same call path.
//! 2. **Tail of the data.** If the end of `data` is reached before a boundary
//!    condition fires, the remaining bytes must be returned as a chunk that
//!    ends exactly at `data.len()`. If instead no boundary fires within `max`
//!    bytes, cut at `offset + max` (saturating, capped at `data.len()`):
//!    ending the chunk at `data.len()` there would stretch it past `max`.
//!    `StorageWriter::write` (`src/system/storage.rs`) keeps the last chunk
//!    of every call as `rest` and prepends it to the next segment, so the
//!    tail is re-chunked together with the next call; returning a shorter
//!    "rest" — or dropping the tail — would silently lose bytes at the
//!    segment border.
//! 3. **SEG_SIZE invariant.** `chunk_data` is called with `rest + segment`:
//!    `segment` is up to SEG_SIZE (1 MB) of fresh data, `rest` is the previous
//!    call's last chunk, so the buffer **may exceed 1 MB**. Every call starts
//!    a fresh chunk at its own offset 0: chunk offsets are **relative to the
//!    passed buffer**, and `Chunk::range()` of neighbouring chunks must tile
//!    the buffer completely without gaps or overlaps. The last chunk of a
//!    call is provisional — storage re-cuts it together with the next
//!    segment — so feeding a file in segment-sized calls with the tail
//!    carried over must cover every byte exactly once (never drop or
//!    duplicate bytes).
//! 4. **`estimate_chunk_count` must not panic** for any input, including an
//!    empty slice (integer division by a `min` of 0 panics — division by zero
//!    in Rust is a defined panic, not undefined behaviour; `ChunkerConfig`
//!    rules out a zero `min`). Pre-allocating slightly more than needed is
//!    fine.
//! 5. **Do not clear the given `empty` vector** — write into it (it is usually
//!    pre-allocated via `estimate_chunk_count`).
//! 6. **Return the `empty` vector (now filled), not a new `Vec`**, otherwise
//!    the pre-allocation of `StorageWriter` is wasted.

use std::fmt::{Debug, Formatter};

use super::ChunkerConfig;

use crate::{Chunk, Chunker};

/// TODO(1): replace the doc comment below with a real description:
/// "Chunker that utilizes <Algorithm> (CDC) algorithm, <one-line summary>."
/// Keep the primary source reference here (authors, venue, year, DOI) —
/// chunkfs requires the original paper for every algorithm chunker.
///
/// TODO(2): pick the constructor shape after the chunker config rule:
///   `new(sizes: ChunkerConfig) -> Self` — the chunk sizes are the only
///   parameters (as in this template and in `GearChunker` of PR #36);
///   `ChunkerConfig` guarantees `0 < min <= avg <= max` on construction and
///   deserialization, so the constructor just stores it;
///   if the algorithm has parameters of its own, give it its own config
///   struct with a `sizes: ChunkerConfig` field and validate only the
///   algorithm's own fields there, as `QuickCdcConfig` does.
/// TODO(3): implement `Default` with the paper's recommended parameters.
/// TODO(4): store the algorithm state as fields (rolling hash, window,
///   masks, ...). Remember `chunk_data` takes `&mut self` — state may carry
///   over between calls, so reset per-buffer state at the start of
///   `chunk_data` (each call is independent: the caller re-feeds the
///   provisional tail as part of the next buffer, see pitfall 3).
pub struct TemplateChunker {
    /// TODO: chunk size limits, valid by construction.
    sizes: ChunkerConfig,
    /// TODO: algorithm state (if any). Keep it simple.
    _state: (),
}

impl TemplateChunker {
    /// TODO: constructor. The sizes arrive validated: `ChunkerConfig::new`
    /// and its deserialization check `0 < min <= avg <= max`, so there is
    /// nothing to assert here — store the config as given.
    pub fn new(sizes: ChunkerConfig) -> Self {
        Self { sizes, _state: () }
    }
}

impl Default for TemplateChunker {
    /// TODO: parameters recommended by the paper.
    fn default() -> Self {
        let sizes = ChunkerConfig::new(2 * crate::KB, 4 * crate::KB, 8 * crate::KB)
            .expect("default sizes are ordered");
        Self::new(sizes)
    }
}

impl Debug for TemplateChunker {
    /// TODO: short human-readable name used in reports and CSV files.
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "Template, sizes: {:?}", self.sizes)
    }
}

impl Chunker for TemplateChunker {
    fn chunk_data(&mut self, data: &[u8], empty: Vec<Chunk>) -> Vec<Chunk> {
        // TODO(5): implement the algorithm loop:
        //
        //   let mut chunks = empty;               // pitfall 5: write into it
        //   if data.is_empty() {
        //       return chunks;                    // pitfall 1: empty buffer
        //   }
        //   let (min, max) = (self.sizes.min(), self.sizes.max());
        //   let mut offset = 0;
        //   while offset < data.len() {
        //       // the scan range is capped at `data.len()`: indexing it
        //       // must not run past the buffer on the true tail
        //       let scan = offset + min .. offset.saturating_add(max).min(data.len());
        //       let boundary = /* find the next boundary in `scan` */;
        //       // pitfall 2: with no boundary within `max` bytes, cut at
        //       // `offset + max` (saturating, then capped at `data.len()`) —
        //       // NOT at `data.len()`, which would stretch the chunk past
        //       // `max`. The bare `data.len()` end is only for the true
        //       // tail, shorter than `max`.
        //       let end = boundary.unwrap_or(offset.saturating_add(max).min(data.len()));
        //       chunks.push(Chunk::new(offset, end - offset));
        //       offset = end;
        //   }
        //   chunks                                    // pitfall 6: return it
        //
        // The boundary condition is the heart of the algorithm (a rolling
        // hash comparison, a local extremum, a parity check, ...). Make it a
        // small private `fn` so it can be unit-tested on artificial inputs
        // without going through `chunk_data`.
        let mut chunks = empty;
        if data.is_empty() {
            return chunks;
        }

        let _ = self.sizes; // TODO: use `sizes.min()` / `sizes.max()` in the loop
        let _ = &self._state; // TODO: use the algorithm state

        // TODO(5a) delete this placeholder once the real implementation is
        // in place. The test module below stays: see its header comment for
        // what to do with the tests.
        chunks.push(Chunk::new(0, data.len()));
        chunks
    }

    fn estimate_chunk_count(&self, data: &[u8]) -> usize {
        // TODO(6): cheap upper-ish bound, must not panic on empty data.
        data.len() / self.sizes.min() + 1
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{RngCore, SeedableRng};

    /// Deterministic test data from a seeded RNG (same helper as in
    /// `gear.rs`).
    fn random(len: usize, seed: u64) -> Vec<u8> {
        let mut bytes = vec![0; len];
        rand::rngs::StdRng::seed_from_u64(seed).fill_bytes(&mut bytes);
        bytes
    }

    /// Template tests: copy them along with the module and adjust to the
    /// algorithm. They encode the pitfalls above as executable checks.
    #[test]
    fn empty_data_produces_no_chunks() {
        // pitfall 1
        let mut chunker = TemplateChunker::default();
        assert!(chunker.chunk_data(&[], Vec::new()).is_empty());
    }

    #[test]
    fn single_byte_is_one_chunk() {
        let mut chunker = TemplateChunker::default();
        let chunks = chunker.chunk_data(&[42], Vec::new());
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0], Chunk::new(0, 1));
    }

    #[test]
    fn chunks_tile_the_whole_input() {
        // pitfalls 2 and 3: no gaps, no overlaps, full coverage
        let data: Vec<u8> = (0..255u8).cycle().take(100_000).collect();
        let mut chunker = TemplateChunker::default();
        let chunks = chunker.chunk_data(&data, Vec::new());

        let mut expected_offset = 0;
        for chunk in &chunks {
            assert_eq!(chunk.offset(), expected_offset, "gap or overlap");
            expected_offset += chunk.length();
        }
        assert_eq!(expected_offset, data.len(), "tail bytes lost");
    }

    #[test]
    fn every_chunk_respects_min_and_max() {
        // the last chunk may be shorter than min (the tail), nothing else.
        // NOTE: keep the input at most `max` bytes: the placeholder below
        // returns the whole buffer as ONE chunk, so a longer input would
        // fail this test before the real algorithm is implemented.
        // NOTE: after the placeholder is replaced, enlarge the input well
        // past `max` (e.g. 1 MiB of random data from a fixed seed): with
        // 8_192 bytes == `max` no chunk can exceed the input length, so the
        // max-cut path of the real algorithm is never exercised here.
        let data: Vec<u8> = (0..=255u8).cycle().take(8_192).collect();
        let mut chunker = TemplateChunker::default();
        let chunks = chunker.chunk_data(&data, Vec::new());

        for (i, chunk) in chunks.iter().enumerate() {
            let is_last = i + 1 == chunks.len();
            assert!(chunk.length() >= chunker.sizes.min() || is_last);
            assert!(chunk.length() <= chunker.sizes.max());
        }
    }

    #[test]
    fn constructor_stores_the_validated_config() {
        // new() takes the sizes as validated by ChunkerConfig and keeps them.
        for (min, avg, max) in [
            (64, 256, 1024),
            (2 * crate::KB, 4 * crate::KB, 8 * crate::KB),
        ] {
            let sizes = ChunkerConfig::new(min, avg, max).expect("valid sizes");
            let chunker = TemplateChunker::new(sizes);
            assert_eq!(chunker.sizes, sizes);
            let data = vec![7u8; 10_000];
            assert_eq!(chunker.estimate_chunk_count(&data), data.len() / min + 1);
        }
    }

    #[test]
    fn estimate_chunk_count_never_panics_and_is_sane() {
        // pitfall 4. The lower bound `est >= data.len() / max` is only
        // meaningful on an input longer than `max`: with the default
        // `max` of 8 KiB every input below 8_192 bytes makes the division
        // zero and the check vacuous, so feed a seeded-random input well
        // past `max` alongside the small ones.
        let chunker = TemplateChunker::default();
        let big = random(crate::MB, 12);
        for data in [&[] as &[u8], &[1u8], &[1u8; 5000], big.as_slice()] {
            let est = chunker.estimate_chunk_count(data);
            assert!(est >= data.len() / chunker.sizes.max());
        }
    }

    #[test]
    fn storage_style_feed_matches_the_whole_buffer_chunking() {
        // pitfall 3, the way `StorageWriter::write` really calls the chunker:
        // every call gets `rest + segment`, the last chunk of every call is
        // kept as the next `rest` and re-cut with the next segment. Seeded
        // random data, because every chunker must behave identically on it.
        //
        // The committed chunk lengths together with the final rest must
        // equal the lengths of the whole buffer cut by a NEW chunker: a
        // chunker that keeps hash state across `chunk_data` calls shifts
        // the boundaries, and only this comparison catches it — coverage
        // checks stay green. And every byte must still end up in exactly
        // one committed chunk (or the final rest) — never dropped, never
        // counted twice.
        let data = random(2 * crate::MB + 123, 9);
        let mut chunker = TemplateChunker::default();
        let mut rest: Vec<u8> = Vec::new();
        let mut lengths: Vec<usize> = Vec::new();
        for segment in data.chunks(crate::MB) {
            let mut buffer = rest;
            buffer.extend_from_slice(segment);

            let mut chunks = chunker.chunk_data(&buffer, Vec::new());
            let mut expected_offset = 0;
            for chunk in &chunks {
                assert_eq!(chunk.offset(), expected_offset, "gap or overlap");
                expected_offset += chunk.length();
            }
            assert_eq!(expected_offset, buffer.len(), "buffer not tiled");

            let tail = chunks.pop().expect("non-empty buffer yields chunks");
            lengths.extend(chunks.iter().map(|chunk| chunk.length()));
            rest = buffer[tail.range()].to_vec();
        }
        lengths.push(rest.len());

        let covered: usize = lengths.iter().sum();
        assert_eq!(covered, data.len(), "bytes dropped or duplicated");

        let whole: Vec<usize> = TemplateChunker::default()
            .chunk_data(&data, Vec::new())
            .iter()
            .map(|chunk| chunk.length())
            .collect();
        assert_eq!(
            lengths, whole,
            "segmented feed must reproduce the whole-buffer chunking"
        );
    }
}
