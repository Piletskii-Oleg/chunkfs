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
    /// Edit a source prefix. Inserts and deletions shift the suffix and can change output size.
    Incremental {
        source: PathBuf,
        /// Percentage of the source prefix to edit, in 0..=100 (at least one byte if positive).
        edit_percentage: u8,
    },
}

/// Dataset size is in bytes. Output must be a new file.
#[derive(Clone, Debug)]
pub struct SeededParameters {
    pub path: PathBuf,
    /// For incremental input, the number of source bytes before edits.
    pub size: usize,
    /// Number of local edits per incremental file, independent of block size.
    /// Zero disables edits. With a positive percentage, each edit needs at least one byte
    /// of the edit budget. Empty input and zero percent always produce no edits.
    pub edit_count: usize,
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
            edit_count: 1,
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
    Incremental(File),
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
        edits: &[Edit],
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
        let mut source_offset = 0;
        // Keep edit payloads independent of block-level duplication decisions.
        let mut edit_rng = StdRng::seed_from_u64(self.seed);
        let mut pending = edits;

        for index in 0..count {
            let len = params.block_size.min(params.size - source_offset);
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
                Input::Incremental(source) => source.read_exact(block)?,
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
                history.seek(SeekFrom::Start(source_offset as u64))?;
                history.write_all(block)?;
            }
            write_edited_block(
                &mut writer,
                block,
                source_offset,
                &mut pending,
                &mut edit_rng,
            )?;
            source_offset += len;
        }
        writer.flush()
    }

    /// Return the dataset and the ordered, non-overlapping edits to its source prefix.
    /// Random and repetitive inputs have no edits. Block duplication is a separate
    /// transformation: set `dedup_percentage` to zero to track all changes to the source.
    pub fn generate_with_edits(
        &self,
        params: SeededParameters,
    ) -> io::Result<(Dataset, Vec<Edit>)> {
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
        let (input, edits) = match &params.kind {
            DatasetKind::Random => (Input::Random, Vec::new()),
            DatasetKind::Repetitive => (Input::Repetitive, Vec::new()),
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
                let edits =
                    plan_edits(params.size, *edit_percentage, params.edit_count, self.seed)?;
                (Input::Incremental(file), edits)
            }
        };
        // create_new also protects a source reached through a symlink or hard link.
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&params.path)?;
        if let Err(error) = self.write_dataset(file, &params, input, &edits) {
            let _ = std::fs::remove_file(&params.path);
            return Err(error);
        }
        Ok((Dataset::new(path, name)?, edits))
    }
}

impl DatasetGenerator for SeededGenerator {
    type Parameters = SeededParameters;

    fn generate(&self, params: Self::Parameters) -> io::Result<Dataset> {
        self.generate_with_edits(params).map(|(dataset, _)| dataset)
    }
}

fn percentage(value: usize, percent: u8) -> usize {
    value / 100 * usize::from(percent) + value % 100 * usize::from(percent) / 100
}

/// A single edit in byte coordinates of the original source prefix.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Edit {
    /// Start of the edit, before any shifts caused by preceding edits.
    pub offset: usize,
    /// Number of source bytes removed (zero for insertions).
    pub removed: usize,
    /// Number of new bytes written (zero for deletions, equal to removed for replacements).
    pub inserted: usize,
}

fn plan_edits(size: usize, percent: u8, count: usize, seed: u64) -> io::Result<Vec<Edit>> {
    if size == 0 || percent == 0 || count == 0 {
        return Ok(Vec::new());
    }
    let budget = percentage(size, percent).max(1);
    if count > budget {
        return Err(invalid("edit_count exceeds the number of bytes to edit"));
    }
    let mut rng = StdRng::seed_from_u64(seed);
    let mut edits = Vec::new();
    edits.try_reserve_exact(count).map_err(io::Error::other)?;
    // One edit per disjoint source interval keeps offsets in original file order.
    let mut start = 0;
    for i in 0..count {
        let end = start + size / count + usize::from(i < size % count);
        let length = budget / count + usize::from(i < budget % count);
        let offset = rng.random_range(start..=end - length);
        let (removed, inserted) = match rng.random_range(0..3) {
            0 => (0, length),
            1 => (length, 0),
            _ => (length, length),
        };
        edits.push(Edit {
            offset,
            removed,
            inserted,
        });
        start = end;
    }
    Ok(edits)
}

fn write_edited_block(
    writer: &mut impl Write,
    block: &mut [u8],
    source_offset: usize,
    pending: &mut &[Edit],
    rng: &mut StdRng,
) -> io::Result<()> {
    let len = block.len();
    // Offsets always refer to the unedited input, even across block boundaries.
    let mut cursor = 0;
    while let Some(edit) = pending.first() {
        if edit.offset >= source_offset + len {
            break;
        }
        let start = edit.offset.saturating_sub(source_offset);
        writer.write_all(&block[cursor..start])?;
        let edit_end = edit.offset + edit.removed;
        let end = (edit_end - source_offset).min(len);
        if edit.removed == 0 {
            for _ in 0..edit.inserted {
                writer.write_all(&[rng.random()])?;
            }
        } else if edit.inserted > 0 {
            // Replacements preserve length, even when split across blocks.
            for byte in &mut block[start..end] {
                *byte = byte.wrapping_add(rng.random_range(1..=255));
            }
            writer.write_all(&block[start..end])?;
        }
        cursor = end;
        if edit_end > source_offset + len {
            break;
        }
        *pending = &pending[1..];
    }
    writer.write_all(&block[cursor..])
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
