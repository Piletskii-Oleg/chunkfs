//! Template for a new chunker module.
//!
//! Copy this file to `src/chunkers/<name>.rs` (e.g. `gear.rs`), rename
//! `TemplateChunker` to `<Name>Chunker`, follow the `TODO` markers and delete
//! them once the step is done. A real chunker built from this template is
//! `src/chunkers/gear.rs` (Gear CDC, Xia et al., 2014).
//!
//! # Pitfalls (read before implementing!)
//!
//! 1. **Empty buffer.** `chunk_data(&[], empty)` must return an *empty* vector
//!    (or the given `empty` vector unchanged). Returning a chunk with length 0,
//!    or panicking on `data.first()`, breaks `StorageWriter::write` for empty
//!    segments.
//! 2. **Tail of the data.** If the end of `data` is reached before a boundary
//!    condition fires, the remaining bytes must be returned as a chunk that
//!    ends exactly at `data.len()` (a chunk, not a "rest": chunkfs feeds the
//!    chunker one SEG_SIZE (1 MB) segment at a time and treats every output
//!    chunk as final — see `StorageWriter::write` in
//!    `src/system/storage.rs`). A "rest" would silently drop data when the
//!    next segment starts with the chunker state reset to a new boundary.
//! 3. **SEG_SIZE invariant.** `chunk_data` is called once per 1 MB segment
//!    (the last segment may be shorter). Every segment starts a fresh chunk
//!    at its own offset 0: chunk offsets are **relative to the segment**, and
//!    `Chunk::range()` of neighbouring chunks must tile the segment
//!    completely without gaps or overlaps. Chunking a 2 MB buffer in two
//!    1 MB calls must cover exactly the same bytes (a chunk may be split at
//!    the segment border — that is expected and fine for dedup stats, but
//!    never drop or duplicate bytes).
//! 4. **`estimate_chunk_count` must not panic** for any input, including an
//!    empty slice (integer division by a `min` of 0 is UB; `ChunkerConfig`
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
///   parameters (as in this template); `ChunkerConfig` guarantees
///   `0 < min <= avg <= max` on construction and deserialization, so the
///   constructor just stores it;
///   if the algorithm has parameters of its own, give it its own config
///   struct with a `sizes: ChunkerConfig` field and validate only the
///   algorithm's own fields there, as `QuickCdcConfig` and `GearConfig` do.
/// TODO(3): implement `Default` with the paper's recommended parameters.
/// TODO(4): store the algorithm state as fields (rolling hash, window,
///   masks, ...). Remember `chunk_data` takes `&mut self` — state may carry
///   over between calls, so reset per-buffer state at the start of
///   `chunk_data` (each segment is independent, see pitfall 3).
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
        //   let mut offset = 0;
        //   while offset < data.len() {
        //       let boundary = /* find next boundary in (offset + min .. offset + max) */;
        //       let end = boundary.unwrap_or(data.len()); // pitfall 2: tail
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

        // TODO(5a) delete this placeholder and the test module below once
        // the real implementation is in place.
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
        // pitfall 4
        let chunker = TemplateChunker::default();
        for data in [&[] as &[u8], &[1u8], &[1u8; 5000]] {
            let est = chunker.estimate_chunk_count(data);
            assert!(est >= data.len() / chunker.sizes.max());
        }
    }

    #[test]
    fn segmentation_by_seg_size_covers_same_bytes() {
        // pitfall 3: 2 MB in two 1 MB calls cover the same 2 MB
        let data: Vec<u8> = (0..=255u8).cycle().take(2 * crate::MB).collect();
        let mut chunker = TemplateChunker::default();
        let whole = chunker.chunk_data(&data, Vec::new());

        let mut chunker = TemplateChunker::default();
        let mut seg1 = chunker.chunk_data(&data[..crate::MB], Vec::new());
        let seg2 = chunker.chunk_data(&data[crate::MB..], Vec::new());
        seg1.extend(seg2);

        let cover = |chunks: &[Chunk]| -> usize { chunks.iter().map(|c| c.length()).sum() };
        assert_eq!(cover(&whole), cover(&seg1));
        assert_eq!(cover(&whole), data.len());
    }
}
