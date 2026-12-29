use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use rand::rngs::StdRng;
use rand::{Rng, RngCore, SeedableRng};

use super::{Dataset, DatasetGenerator};

/// Input model for a reproducible dataset.
#[derive(Clone, Debug)]
pub enum DatasetKind {
    /// Uniform random bytes before intentional block duplication.
    Random,
    /// Blocks containing a repeating, seeded 64-byte motif.
    Repetitive,
    /// A prefix of a real file with local replacements and balanced insertions/deletions.
    Incremental {
        source: PathBuf,
        /// Percentage of each block occupied by the local edit region, in 0..=100.
        edit_percentage: u8,
    },
}

/// Dataset size is in bytes. Output must be a new file.
#[derive(Clone, Debug)]
pub struct SeededParameters {
    pub path: PathBuf,
    pub size: usize,
    pub kind: DatasetKind,
    /// Percentage of blocks after the first copied from a uniformly chosen previous block.
    /// This is a generation parameter, not the measured CDC deduplication ratio.
    pub dedup_percentage: u8,
    pub block_size: usize,
}

impl SeededParameters {
    pub fn new(path: impl Into<PathBuf>, size: usize, kind: DatasetKind) -> Self {
        Self {
            path: path.into(),
            size,
            kind,
            dedup_percentage: 0,
            block_size: 4096,
        }
    }
}

/// Uses a fresh seeded RNG per generation; paths and previous calls do not affect bytes.
/// Reproducibility assumes the same locked `rand` version and unchanged source file.
#[derive(Clone, Copy, Debug)]
pub struct SeededGenerator {
    seed: u64,
}

enum Input {
    Random,
    Repetitive,
    Incremental(File, u8),
}

impl SeededGenerator {
    pub fn new(seed: u64) -> Self {
        Self { seed }
    }

    fn write_dataset(
        &self,
        file: File,
        params: &SeededParameters,
        mut input: Input,
    ) -> io::Result<()> {
        let mut writer = BufWriter::new(file);
        let mut rng = StdRng::seed_from_u64(self.seed);
        let count = params.size.div_ceil(params.block_size);
        let mut candidates = count.saturating_sub(1);
        let mut copies = percentage(candidates, params.dedup_percentage);
        let mut buffer = Vec::new();
        buffer
            .try_reserve_exact(params.size.min(params.block_size))
            .map_err(io::Error::other)?;
        buffer.resize(params.size.min(params.block_size), 0);
        // Keep block history separate from the output, which incremental edits may shift.
        let dir = params
            .path
            .parent()
            .filter(|dir| !dir.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let mut history = (copies > 0)
            .then(|| tempfile::tempfile_in(dir))
            .transpose()?;
        let mut written = 0;

        for index in 0..count {
            let len = params.block_size.min(params.size - written);
            let block = &mut buffer[..len];
            match &mut input {
                Input::Random => rng.fill_bytes(block),
                Input::Repetitive => {
                    let motif_len = block.len().min(64);
                    rng.fill_bytes(&mut block[..motif_len]);
                    for i in motif_len..block.len() {
                        block[i] = block[i % motif_len];
                    }
                }
                Input::Incremental(source, edit_percentage) => {
                    source.read_exact(block)?;
                    edit_region(block, *edit_percentage, &mut rng);
                }
            }
            let duplicate = if index == 0 {
                false
            } else {
                let selected = rng.random_range(0..candidates) < copies;
                candidates -= 1;
                selected
            };
            if let Some(history) = &mut history {
                if duplicate {
                    copies -= 1;
                    let previous = rng.random_range(0..index);
                    history.seek(SeekFrom::Start((previous * params.block_size) as u64))?;
                    history.read_exact(block)?;
                }
                history.seek(SeekFrom::Start(written as u64))?;
                history.write_all(block)?;
            }
            writer.write_all(block)?;
            written += len;
        }
        writer.flush()
    }
}

impl DatasetGenerator for SeededGenerator {
    type Parameters = SeededParameters;

    fn generate(&self, params: Self::Parameters) -> io::Result<Dataset> {
        if params.block_size == 0 || params.dedup_percentage > 100 {
            return Err(invalid(
                "block_size must be positive and dedup_percentage in 0..=100",
            ));
        }
        let path = params
            .path
            .to_str()
            .ok_or_else(|| invalid("output path must be UTF-8"))?;
        let name = params
            .path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| invalid("output path must name a file"))?;
        let input = match &params.kind {
            DatasetKind::Random => Input::Random,
            DatasetKind::Repetitive => Input::Repetitive,
            DatasetKind::Incremental {
                source,
                edit_percentage,
            } => {
                if *edit_percentage > 100 {
                    return Err(invalid("edit_percentage must be in 0..=100"));
                }
                let file = File::open(source)?;
                let size = u64::try_from(params.size).map_err(|_| invalid("size exceeds u64"))?;
                let metadata = file.metadata()?;
                if !metadata.is_file() || metadata.len() < size {
                    return Err(invalid(
                        "source must be a regular file containing at least size bytes",
                    ));
                }
                Input::Incremental(file, *edit_percentage)
            }
        };
        // create_new also protects a source reached through a symlink or hard link.
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&params.path)?;
        if let Err(error) = self.write_dataset(file, &params, input) {
            let _ = std::fs::remove_file(&params.path);
            return Err(error);
        }
        Dataset::new(path, name)
    }
}

fn percentage(value: usize, percent: u8) -> usize {
    value / 100 * usize::from(percent) + value % 100 * usize::from(percent) / 100
}

fn edit_region(block: &mut [u8], percent: u8, rng: &mut StdRng) {
    if percent == 0 || block.is_empty() {
        return;
    }
    let len = percentage(block.len(), percent).max(1);
    let start = rng.random_range(0..=block.len() - len);
    let region = &mut block[start..start + len];
    let shift = rng.random_range(1..=len);
    match rng.random_range(0..3) {
        0 => {
            for byte in region {
                *byte = byte.wrapping_add(rng.random_range(1..=255));
            }
        }
        1 => {
            region.copy_within(..len - shift, shift);
            rng.fill_bytes(&mut region[..shift]);
        }
        _ => {
            region.copy_within(shift.., 0);
            rng.fill_bytes(&mut region[len - shift..]);
        }
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
