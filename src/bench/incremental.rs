//! Reproducible version chains and pairwise chunk stability measurements.

use super::generator::{DatasetKind, Edit, SeededGenerator, SeededParameters};
use super::Dataset;
use crate::Chunk;
use serde::Serialize;
use std::collections::HashSet;
use std::io::{self, Write};
use std::path::Path;

#[derive(Debug, Clone, Copy)]
pub struct IncrementalScenario {
    /// Number of transitions after the supplied v0.
    pub steps: usize,
    pub seed: u64,
    pub edit_count: usize,
    pub edit_percentage: u8,
}

#[derive(Debug)]
pub struct Version {
    pub dataset: Dataset,
    /// Changes from the preceding version in its original coordinates.
    pub edits: Vec<Edit>,
}

impl IncrementalScenario {
    /// Generate v1..vN in an existing directory. The supplied v0 stays in place.
    pub fn generate(&self, base: Dataset, dir: &Path) -> io::Result<Vec<Version>> {
        let mut versions = vec![Version {
            dataset: base,
            edits: Vec::new(),
        }];
        for i in 0..self.steps {
            let previous = &versions[i].dataset;
            let mut params = SeededParameters::new(
                dir.join(format!("v{}", i + 1)),
                previous.size,
                DatasetKind::Incremental {
                    source: previous.path.clone().into(),
                    edit_percentage: self.edit_percentage,
                },
            );
            params.edit_count = self.edit_count;
            let generator = SeededGenerator::new(self.seed.wrapping_add(i as u64));
            let (dataset, edits) = generator.generate_with_edits(params)?;
            versions.push(Version { dataset, edits });
        }
        Ok(versions)
    }
}

/// One CSV row per adjacent pair. Only internal boundaries count.
/// Both outside-edit metrics exclude old boundaries strictly inside deleted or
/// replaced spans from both numerator and denominator. Each old boundary counts
/// separately, even if a deletion maps two endpoints to the same position.
/// Ratios with a zero denominator are left blank in CSV.
#[derive(Debug, Serialize)]
pub struct Transition<'a> {
    pub algorithm: &'a str,
    pub from_version: usize,
    pub to_version: usize,
    pub old_bytes: usize,
    pub new_bytes: usize,
    pub old_chunks: usize,
    pub new_chunks: usize,
    pub edit_count: usize,
    pub edited_bytes: usize,
    /// Fraction of all old boundaries found at unchanged byte offsets.
    pub boundary_match_absolute: Option<f64>,
    /// Fraction of old boundaries outside edits found at unchanged byte offsets.
    pub boundary_match_absolute_outside_edits: Option<f64>,
    /// Same population, with offsets adjusted for preceding insertions and deletions.
    pub boundary_match_adjusted: Option<f64>,
    pub affected_bytes: usize,
    pub change_amplification: Option<f64>,
}

/// Map sorted old boundaries through sorted edits in one forward pass.
/// A boundary at an insertion stays before it. Boundaries strictly inside
/// removed spans disappear; the right endpoint maps past the replacement.
fn outside_boundaries<'a>(
    boundaries: impl Iterator<Item = usize> + 'a,
    mut edits: &'a [Edit],
) -> impl Iterator<Item = (usize, usize)> + 'a {
    let mut removed = 0;
    let mut inserted = 0;
    boundaries.filter_map(move |pos| {
        while let Some(edit) = edits.first() {
            if pos <= edit.offset {
                break;
            }
            if pos < edit.offset + edit.removed {
                return None;
            }
            removed += edit.removed;
            inserted += edit.inserted;
            edits = &edits[1..];
        }
        Some((pos, pos - removed + inserted))
    })
}

struct Snapshot {
    data: Vec<u8>,
    chunks: Vec<Chunk>,
}

impl Snapshot {
    fn boundaries(&self) -> impl Iterator<Item = usize> + '_ {
        self.chunks.iter().skip(1).map(Chunk::offset)
    }

    fn compare<'a>(
        &self,
        new: &Self,
        edits: &[Edit],
        algorithm: &'a str,
        i: usize,
    ) -> Transition<'a> {
        let boundaries: HashSet<_> = new.boundaries().collect();
        let total = self.chunks.len().saturating_sub(1);
        let fraction = |hits: usize, total: usize| (total != 0).then(|| hits as f64 / total as f64);
        let absolute = self
            .boundaries()
            .filter(|pos| boundaries.contains(pos))
            .count();
        let mut outside = 0;
        let mut absolute_outside = 0;
        let mut adjusted = 0;
        for (original, shifted) in outside_boundaries(self.boundaries(), edits) {
            outside += 1;
            absolute_outside += usize::from(boundaries.contains(&original));
            adjusted += usize::from(boundaries.contains(&shifted));
        }

        let old_contents: HashSet<_> = self.chunks.iter().map(|c| &self.data[c.range()]).collect();
        let affected_bytes: usize = new
            .chunks
            .iter()
            .filter(|c| !old_contents.contains(&new.data[c.range()]))
            .map(Chunk::length)
            .sum();
        let edited_bytes: usize = edits.iter().map(|e| e.removed.max(e.inserted)).sum();
        Transition {
            algorithm,
            from_version: i,
            to_version: i + 1,
            old_bytes: self.data.len(),
            new_bytes: new.data.len(),
            old_chunks: self.chunks.len(),
            new_chunks: new.chunks.len(),
            edit_count: edits.len(),
            edited_bytes,
            boundary_match_absolute: fraction(absolute, total),
            boundary_match_absolute_outside_edits: fraction(absolute_outside, outside),
            boundary_match_adjusted: fraction(adjusted, outside),
            affected_bytes,
            change_amplification: (edited_bytes != 0)
                .then(|| affected_bytes as f64 / edited_bytes as f64),
        }
    }
}

/// Feed each complete version to the same callback, including v0. Stateful
/// chunkers should finalize their version in the callback before returning.
pub fn measure<'a>(
    versions: &[Version],
    algorithm: &'a str,
    mut chunk_version: impl FnMut(&[u8]) -> Vec<Chunk>,
) -> io::Result<Vec<Transition<'a>>> {
    let mut previous: Option<Snapshot> = None;
    let mut rows = Vec::new();
    for (i, version) in versions.iter().enumerate() {
        let data = std::fs::read(&version.dataset.path)?;
        let chunks = chunk_version(&data);
        let mut covered = 0;
        for chunk in &chunks {
            if chunk.offset() != covered
                || chunk.length() == 0
                || chunk.length() > data.len() - covered
            {
                return Err(io::Error::other("invalid chunk coverage"));
            }
            covered += chunk.length();
        }
        if covered != data.len() {
            return Err(io::Error::other("incomplete chunk coverage"));
        }
        let current = Snapshot { data, chunks };
        if let Some(old) = previous {
            rows.push(old.compare(&current, &version.edits, algorithm, i - 1));
        }
        previous = Some(current);
    }
    Ok(rows)
}

/// Write a single CSV header followed by all algorithms' measurements.
pub fn write_csv(output: impl Write, rows: &[Transition<'_>]) -> io::Result<()> {
    let mut writer = csv::Writer::from_writer(output);
    for row in rows {
        writer.serialize(row)?;
    }
    writer.flush()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replacements_compare_the_same_boundaries_outside_edits() {
        let old = Snapshot {
            data: vec![0; 16],
            chunks: vec![
                Chunk::new(0, 4),
                Chunk::new(4, 4),
                Chunk::new(8, 4),
                Chunk::new(12, 4),
            ],
        };
        let new = Snapshot {
            data: vec![1; 16],
            chunks: vec![Chunk::new(0, 4), Chunk::new(4, 4), Chunk::new(8, 8)],
        };
        // Offset 4 is inside the replacement, 8 is its endpoint, 12 is missing.
        let partial = old.compare(
            &new,
            &[Edit {
                offset: 0,
                removed: 8,
                inserted: 8,
            }],
            "test",
            0,
        );
        assert_eq!(partial.boundary_match_absolute, Some(2.0 / 3.0));
        assert_eq!(partial.boundary_match_absolute_outside_edits, Some(0.5));
        assert_eq!(partial.boundary_match_adjusted, Some(0.5));

        let fixed = Snapshot {
            data: vec![1; 16],
            chunks: old.chunks.clone(),
        };
        let full = old.compare(
            &fixed,
            &[Edit {
                offset: 0,
                removed: 16,
                inserted: 16,
            }],
            "test",
            0,
        );
        assert_eq!(full.boundary_match_absolute, Some(1.0));
        assert_eq!(full.boundary_match_absolute_outside_edits, None);
        assert_eq!(full.boundary_match_adjusted, None);
    }

    #[test]
    fn deleted_interiors_are_lost_and_replacements_preserve_both_edges() {
        let edits = [
            Edit {
                offset: 2,
                removed: 0,
                inserted: 3,
            },
            Edit {
                offset: 6,
                removed: 4,
                inserted: 0,
            },
            Edit {
                offset: 12,
                removed: 2,
                inserted: 2,
            },
        ];
        let mapped: Vec<_> =
            outside_boundaries([2, 4, 6, 8, 10, 12, 13, 14, 15].into_iter(), &edits).collect();
        assert_eq!(
            mapped,
            [
                (2, 2),
                (4, 7),
                (6, 9),
                (10, 9),
                (12, 11),
                (14, 13),
                (15, 14)
            ]
        );
    }
}
