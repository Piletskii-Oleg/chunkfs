use crate::MB;
use chrono::{DateTime, Utc};
use std::fmt::{Debug, Display, Formatter};
use std::fs::File;
use std::io;
use std::iter::Sum;
use std::ops::{Add, AddAssign};
use std::path::Path;
use std::time::Duration;

#[derive(Default, Clone)]
pub struct MeasureResult {
    pub date: DateTime<Utc>,
    pub name: String,
    pub chunker: String,
    pub size: usize,
    pub dedup_ratio: f64,
    pub full_dedup_ratio: f64,
    pub avg_chunk_size: usize,
    pub chunk_count: usize,
    pub measurement: TimeMeasurement,
    pub throughput: Throughput,
    pub file_name: String,
    pub path: String,
}

impl MeasureResult {
    /// Writes the measurement to a csv file specified by path.
    /// Measurement units are seconds.
    ///
    /// # Behavior
    /// * If the file does not exist, creates it and writes the measurements.
    /// * If it exists, appends the measurements.
    /// * An exclusive file lock keeps concurrent writers from losing rows or repeating the header.
    pub fn write_to_csv<P: AsRef<Path>>(&self, path: P) -> io::Result<()> {
        self.append_to_csv(Self::open_csv(path)?)
    }

    /// Opens a csv file for [`append_to_csv`](Self::append_to_csv), creating it if it does not
    /// exist and keeping its contents if it does.
    pub fn open_csv<P: AsRef<Path>>(path: P) -> io::Result<File> {
        File::options()
            // Windows can lock only a file opened for reading or full writing, not for appending
            // alone. Elsewhere a report may be write-only.
            .read(cfg!(windows))
            .append(true)
            .create(true)
            .open(path)
    }

    /// Does the same as [`write_to_csv`](Self::write_to_csv) for a file opened with
    /// [`open_csv`](Self::open_csv), so that the caller can check the file before the write.
    pub fn append_to_csv(&self, file: File) -> io::Result<()> {
        // Held until `writer` drops the file, after the flush.
        file.lock()?;
        let is_empty = file.metadata()?.len() == 0;
        let mut writer = csv::WriterBuilder::new()
            .has_headers(is_empty)
            .from_writer(file);

        let serializable = SerializableResult::new(self);

        writer.serialize(serializable)?;
        writer.flush()?;

        Ok(())
    }
}

impl Debug for MeasureResult {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Dataset: {}\n{:?}\nDedup ratio: {:.3}",
            self.name, self.measurement, self.dedup_ratio
        )
    }
}

#[serde_with::serde_as]
#[derive(serde::Serialize)]
struct SerializableResult {
    #[serde_with(as = "serialize_dt")]
    pub date: DateTime<Utc>,
    pub name: String,
    pub chunker: String,
    pub size: usize,
    pub dedup_ratio: f64,
    pub full_dedup_ratio: f64,
    pub avg_chunk_size: usize,
    pub chunk_count: usize,
    #[serde_as(as = "serde_with::DurationSecondsWithFrac<f64>")]
    pub write_time: Duration,
    #[serde_as(as = "serde_with::DurationSecondsWithFrac<f64>")]
    pub read_time: Duration,
    #[serde_as(as = "serde_with::DurationSecondsWithFrac<f64>")]
    pub chunk_time: Duration,
    #[serde_as(as = "serde_with::DurationSecondsWithFrac<f64>")]
    pub hash_time: Duration,
    pub chunk_throughput: f64,
    pub hash_throughput: f64,
    pub write_throughput: f64,
    pub read_throughput: f64,
    pub path: String,
}

impl SerializableResult {
    fn new(result: &MeasureResult) -> SerializableResult {
        Self {
            date: result.date,
            name: result.name.clone(),
            chunker: result.chunker.clone(),
            size: result.size,
            dedup_ratio: result.dedup_ratio,
            full_dedup_ratio: result.full_dedup_ratio,
            avg_chunk_size: result.avg_chunk_size,
            chunk_count: result.chunk_count,
            write_time: result.measurement.write_time,
            read_time: result.measurement.read_time,
            chunk_time: result.measurement.chunk_time,
            hash_time: result.measurement.hash_time,
            chunk_throughput: result.throughput.chunk,
            hash_throughput: result.throughput.hash,
            write_throughput: result.throughput.write,
            read_throughput: result.throughput.read,
            path: result.path.clone(),
        }
    }
}

#[derive(Default, Copy, Clone)]
pub struct TimeMeasurement {
    pub write_time: Duration,
    pub read_time: Duration,
    pub chunk_time: Duration,
    pub hash_time: Duration,
}

impl Add for TimeMeasurement {
    type Output = TimeMeasurement;

    fn add(self, rhs: Self) -> Self::Output {
        let mut measurement = self;
        measurement.read_time += rhs.read_time;
        measurement.write_time += rhs.write_time;
        measurement.chunk_time += rhs.chunk_time;
        measurement.hash_time += rhs.hash_time;
        measurement
    }
}

impl AddAssign for TimeMeasurement {
    fn add_assign(&mut self, rhs: Self) {
        self.read_time += rhs.read_time;
        self.write_time += rhs.write_time;
        self.chunk_time += rhs.chunk_time;
        self.hash_time += rhs.hash_time;
    }
}

impl Debug for TimeMeasurement {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Read time: {:?}\nWrite time: {:?}\nChunk time: {:?}\nHash time: {:?}",
            self.read_time, self.write_time, self.chunk_time, self.hash_time,
        )
    }
}

impl Sum for TimeMeasurement {
    fn sum<I: Iterator<Item = Self>>(iter: I) -> Self {
        iter.fold(TimeMeasurement::default(), |acc, next| acc + next)
    }
}

#[derive(Copy, Clone, Default)]
pub struct Throughput {
    pub chunk: f64,
    pub hash: f64,
    pub write: f64,
    pub read: f64,
}

impl Throughput {
    pub fn new(size: usize, measurement: TimeMeasurement) -> Self {
        let size_mib = size as f64 / MB as f64;
        Self {
            chunk: size_mib / measurement.chunk_time.as_secs_f64(),
            hash: size_mib / measurement.hash_time.as_secs_f64(),
            write: size_mib / measurement.write_time.as_secs_f64(),
            read: size_mib / measurement.read_time.as_secs_f64(),
        }
    }
}

impl Display for Throughput {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Chunk throughput: {:.3} MB/s\
        \nHash throughput: {:.3} MB/s\
        \nWrite throughput: {:.3} MB/s\
        \nRead throughput: {:.3} MB/s",
            self.chunk, self.hash, self.write, self.read
        )
    }
}

#[derive(Debug)]
pub struct DedupMeasurement {
    pub name: String,
    pub dedup_ratio: f64,
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;

    use super::*;
    use crate::KB;

    #[test]
    fn concurrent_first_writes_keep_every_row_under_one_header() {
        const WRITERS: usize = 8;
        let dir = tempfile::tempdir().unwrap();
        for round in 0..100 {
            let path = dir.path().join(format!("{round}.csv"));
            let barrier = Barrier::new(WRITERS);
            std::thread::scope(|scope| {
                for writer in 0..WRITERS {
                    let (path, barrier) = (&path, &barrier);
                    scope.spawn(move || {
                        let result = MeasureResult {
                            name: format!("dataset-{writer}"),
                            ..Default::default()
                        };
                        barrier.wait();
                        result.write_to_csv(path).unwrap();
                    });
                }
            });

            let report = std::fs::read_to_string(&path).unwrap();
            let lines: Vec<&str> = report.lines().collect();
            assert_eq!(lines.len(), WRITERS + 1, "{report}");
            assert!(lines[0].starts_with("date,name,"), "{report}");
            for writer in 0..WRITERS {
                let name = format!(",dataset-{writer},");
                let rows = lines.iter().filter(|line| line.contains(&name)).count();
                assert_eq!(rows, 1, "{name}\n{report}");
            }
        }
    }

    #[test]
    fn an_empty_existing_file_gets_a_header() {
        let file = tempfile::NamedTempFile::new().unwrap();
        MeasureResult::default().write_to_csv(file.path()).unwrap();
        let report = std::fs::read_to_string(file.path()).unwrap();
        assert_eq!(report.lines().count(), 2, "{report}");
        assert!(report.starts_with("date,name,"), "{report}");
    }

    #[test]
    fn throughput_preserves_fractional_mib() {
        let second = Duration::from_secs(1);
        let measurement = TimeMeasurement {
            chunk_time: second,
            hash_time: second,
            write_time: second,
            read_time: second,
        };

        for (size, expected) in [(512 * KB, 0.5), (1536 * KB, 1.5)] {
            let throughput = Throughput::new(size, measurement);
            assert_eq!(throughput.chunk, expected);
            assert_eq!(throughput.hash, expected);
            assert_eq!(throughput.write, expected);
            assert_eq!(throughput.read, expected);
        }
    }
}
