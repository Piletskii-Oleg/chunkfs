use std::collections::HashMap;
use std::fmt;

use serde::{Deserialize, Serialize};

use super::ChunkerConfig;
use crate::{Chunk, Chunker, KB};

mod rabin;

/// QuickCDC parameters in bytes. `sizes` is valid by construction; `QuickChunker::new` validates
/// the other fields.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct QuickCdcConfig {
    pub sizes: ChunkerConfig,
    /// Bytes bypassed before Rabin scanning; at most `sizes.min()`. Zero disables this jump.
    pub skip_bytes: usize,
    /// Mask bits added before `sizes.avg()` and removed afterwards; zero gives plain BSW.
    pub normalization_bits: u8,
    /// Bytes at each end of a chunk that identify it in the index; in `1..=8`, at most
    /// `sizes.min()`.
    pub feature_bytes: u8,
    /// Entries kept in each of the front and end indexes. Both are cleared when a new entry would
    /// exceed it. Must be positive.
    pub index_capacity: usize,
    /// Jump to the predicted end of a chunk whose front and end match a chunk seen before.
    pub duplicate_jumps: bool,
}

impl QuickCdcConfig {
    pub fn new(sizes: ChunkerConfig) -> Self {
        Self {
            sizes,
            skip_bytes: sizes.min(),
            normalization_bits: 1,
            feature_bytes: sizes.min().min(3) as u8,
            index_capacity: 65536,
            duplicate_jumps: true,
        }
    }

    pub fn validate(&self) -> Result<(), QuickCdcConfigError> {
        let invalid = |message| Err(QuickCdcConfigError(message));
        if self.skip_bytes > self.sizes.min() {
            return invalid("skip_bytes must not exceed sizes.min");
        }
        if !(1..=8).contains(&self.feature_bytes)
            || usize::from(self.feature_bytes) > self.sizes.min()
        {
            return invalid("feature_bytes must be in 1..=8 and not exceed sizes.min");
        }
        if self.index_capacity == 0 {
            return invalid("index_capacity must be positive");
        }
        let bits = usize::BITS - (self.sizes.avg() - 1).leading_zeros();
        if bits + u32::from(self.normalization_bits) > 53 {
            return invalid("normalized mask must fit the 53-bit Rabin fingerprint");
        }
        Ok(())
    }
}

impl Default for QuickCdcConfig {
    fn default() -> Self {
        let sizes = ChunkerConfig::new(2 * KB, 8 * KB, 64 * KB).expect("default sizes are ordered");
        Self::new(sizes)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QuickCdcConfigError(&'static str);

impl fmt::Display for QuickCdcConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for QuickCdcConfigError {}

/// Counters saturate at u64::MAX. Reprocessed ChunkFS tails count as additional input.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct QuickCdcStats {
    pub input_bytes: u64,
    pub scanned_bytes: u64,
    pub jumped_bytes: u64,
    pub duplicate_jumps: u64,
    pub index_resets: u64,
}

impl QuickCdcStats {
    /// Bytes not fed to the rolling fingerprint, including minimum skips and deferred tails.
    /// Feature-vector probes are not rolling-hash operations.
    pub fn skipped_bytes(&self) -> u64 {
        self.input_bytes.saturating_sub(self.scanned_bytes)
    }
}

/// QuickCDC (Xu/Zhang, 2021), with sparse bounded front/end indexes.
/// Learned feature matches are predictions, not content-equality checks.
/// All bytes are returned as chunks; the last chunk remains provisional for ChunkFS.
pub struct QuickChunker {
    config: QuickCdcConfig,
    tables: rabin::Tables,
    front: HashMap<u64, usize>,
    end: HashMap<u64, usize>,
    masks: (u64, u64),
    stats: QuickCdcStats,
}

impl QuickChunker {
    pub fn new(config: QuickCdcConfig) -> Result<Self, QuickCdcConfigError> {
        config.validate()?;
        let bits = usize::BITS - (config.sizes.avg() - 1).leading_zeros();
        let normalization = u32::from(config.normalization_bits);
        let masks = (
            (1u64 << (bits + normalization)) - 1,
            (1u64 << bits.saturating_sub(normalization)) - 1,
        );
        Ok(Self {
            config,
            masks,
            tables: rabin::Tables::new(),
            front: HashMap::new(),
            end: HashMap::new(),
            stats: QuickCdcStats::default(),
        })
    }

    pub fn config(&self) -> &QuickCdcConfig {
        &self.config
    }
    pub fn stats(&self) -> QuickCdcStats {
        self.stats
    }
    pub fn reset_stats(&mut self) {
        self.stats = QuickCdcStats::default();
    }
    pub fn clear_history(&mut self) {
        self.front.clear();
        self.end.clear();
    }

    fn scan(&mut self, data: &[u8]) -> usize {
        let limit = data.len().min(self.config.sizes.max());
        // Warm the complete window so minimum skipping preserves reference fingerprints.
        let start = self
            .config
            .skip_bytes
            .min(limit)
            .saturating_sub(rabin::WINDOW);
        let mut window = rabin::Window::default();
        for (index, &byte) in data.iter().take(limit).enumerate().skip(start) {
            let fingerprint = window.push(byte, &self.tables);
            self.stats.scanned_bytes = self.stats.scanned_bytes.saturating_add(1);
            let len = index + 1;
            let mask = if len <= self.config.sizes.avg() {
                self.masks.0
            } else {
                self.masks.1
            };
            if len >= self.config.sizes.min() && fingerprint & mask == 0 {
                return len;
            }
        }
        limit
    }

    fn remember(&mut self, data: &[u8]) {
        let width = usize::from(self.config.feature_bytes);
        let front = feature(&data[..width]);
        let end = feature(&data[data.len() - width..]);
        if (!self.front.contains_key(&front) && self.front.len() == self.config.index_capacity)
            || (!self.end.contains_key(&end) && self.end.len() == self.config.index_capacity)
        {
            self.clear_history();
            self.stats.index_resets = self.stats.index_resets.saturating_add(1);
        }
        self.front.insert(front, data.len());
        self.end.insert(end, data.len());
    }
}

impl Chunker for QuickChunker {
    fn chunk_data(&mut self, data: &[u8], mut chunks: Vec<Chunk>) -> Vec<Chunk> {
        self.stats.input_bytes = self.stats.input_bytes.saturating_add(data.len() as u64);
        let width = usize::from(self.config.feature_bytes);
        let mut offset = 0;
        while offset < data.len() {
            let remaining = &data[offset..];
            let prediction = if self.config.duplicate_jumps && remaining.len() >= width {
                self.front.get(&feature(&remaining[..width])).copied()
            } else {
                None
            };
            let len = match prediction {
                // Do not commit fallback cuts until the predicted end becomes available.
                Some(len) if len > remaining.len() => remaining.len(),
                Some(len) if self.end.get(&feature(&remaining[len - width..len])) == Some(&len) => {
                    self.stats.duplicate_jumps = self.stats.duplicate_jumps.saturating_add(1);
                    self.stats.jumped_bytes = self.stats.jumped_bytes.saturating_add(len as u64);
                    len
                }
                _ => self.scan(remaining),
            };
            chunks.push(Chunk::new(offset, len));
            if self.config.duplicate_jumps && len < remaining.len() {
                self.remember(&remaining[..len]);
            }
            offset += len;
        }
        chunks
    }

    fn estimate_chunk_count(&self, data: &[u8]) -> usize {
        data.len().div_ceil(self.config.sizes.min())
    }
}

impl Default for QuickChunker {
    fn default() -> Self {
        Self::new(QuickCdcConfig::default()).expect("valid default QuickCDC config")
    }
}

impl fmt::Debug for QuickChunker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QuickCDC")
            .field("config", &self.config)
            .finish()
    }
}

fn feature(bytes: &[u8]) -> u64 {
    bytes.iter().enumerate().fold(0, |key, (index, &byte)| {
        key | (u64::from(byte) << (index * 8))
    })
}
