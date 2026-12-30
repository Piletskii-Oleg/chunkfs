use chunkfs::bench::{CDCFixture, Dataset, MeasureResult};
use chunkfs::chunkers::{
    ChunkerConfig, ChunkerRegistry, QuickCdcConfig, QuickChunker, RegistryError,
};
use chunkfs::hashers::{Sha256Hasher, SimpleHasher};
use chunkfs::{ChunkHash, ChunkerRef, DataContainer, Hasher, IterableDatabase, KB};
use clap::{Args, Parser, Subcommand, ValueEnum};
use same_file::Handle;
use serde::Deserialize;
use std::collections::HashMap;
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};

#[derive(ValueEnum, Deserialize, Debug, Copy, Clone, PartialEq, Eq)]
#[serde(rename_all(deserialize = "kebab-case"))]
enum SeqOperationMode {
    Increasing,
    Decreasing,
}

fn chunker_help() -> String {
    format!(
        "Chunking algorithm validated via ChunkerRegistry (available: {})",
        ChunkerRegistry::list().join(", ")
    )
}

fn resolve_chunker_name(args: &CliArgs) -> io::Result<&str> {
    if args.chunker == "seq" {
        let mode = args.seq_mode.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "SeqCDC requires 'seq-mode' set to 'increasing' or 'decreasing' \
                 (or pass '--chunker seq-inc' / '--chunker seq-dec')",
            )
        })?;
        return Ok(match mode {
            SeqOperationMode::Increasing => "seq-inc",
            SeqOperationMode::Decreasing => "seq-dec",
        });
    }

    if args.seq_mode.is_some() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "'--seq-mode' can only be used with '--chunker seq' (got '--chunker {}')",
                args.chunker
            ),
        ));
    }

    Ok(args.chunker.as_str())
}

fn get_chunker(args: &CliArgs) -> io::Result<ChunkerRef> {
    let bytes = |size: usize| {
        size.checked_mul(KB)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "chunk size exceeds usize"))
    };
    let sizes = ChunkerConfig::new(bytes(args.min)?, bytes(args.avg)?, bytes(args.max)?);
    let sizes = sizes.map_err(|error| {
        let message = format!("invalid chunk sizes (in bytes): {error}");
        io::Error::new(io::ErrorKind::InvalidInput, message)
    })?;

    let registry_name = resolve_chunker_name(args)?;
    let chunker = ChunkerRegistry::get(registry_name, sizes).map_err(|err| match err {
        RegistryError::UnknownChunker(name) => io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "unknown chunker '{name}'; available chunkers: {}",
                ChunkerRegistry::list().join(", ")
            ),
        ),
        RegistryError::InvalidConfig(error) => io::Error::new(io::ErrorKind::InvalidInput, error),
    })?;

    if registry_name == "quick"
        && (args.quick_jump.is_some()
            || args.quick_normalization != default_quick_normalization()
            || args.quick_no_duplicate_jumps)
    {
        let mut config = QuickCdcConfig::new(sizes);
        if let Some(jump) = args.quick_jump {
            config.skip_bytes = bytes(jump)?;
        }
        config.normalization_bits = args.quick_normalization;
        config.duplicate_jumps = !args.quick_no_duplicate_jumps;
        return Ok(QuickChunker::new(config)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?
            .into());
    }

    Ok(chunker)
}

/// Opens the report for appending. Rejects a report path that leads to the dataset, also through
/// a symbolic or hard link. The check covers the returned file itself, so a later change of the
/// path cannot redirect the write.
fn open_report(report: &Path, dataset: &Path, dataset_handle: &Handle) -> io::Result<File> {
    let file = MeasureResult::open_csv(report)?;
    if Handle::from_file(file.try_clone()?)? == *dataset_handle {
        let message = format!(
            "cannot write report '{}' because it points to the input dataset '{}'. \
             Choose a different directory with --report-path.",
            report.display(),
            dataset.display()
        );
        return Err(io::Error::new(io::ErrorKind::InvalidInput, message));
    }
    Ok(file)
}

fn measurement_dataset(path: &str, name: &str) -> io::Result<Dataset> {
    let dataset = Dataset::new(path, name)?;
    if dataset.size == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("dataset '{path}' is empty"),
        ));
    }
    Ok(dataset)
}

fn default_quick_normalization() -> u8 {
    1
}

#[derive(ValueEnum, Deserialize, Debug, Copy, Clone, PartialEq)]
#[serde(rename_all(deserialize = "kebab-case"))]
enum CliDatabase {
    Hashmap,
}

#[derive(ValueEnum, Deserialize, Debug, Copy, Clone, PartialEq)]
#[serde(rename_all(deserialize = "kebab-case"))]
enum CliHasher {
    Sha256,
    Simple,
}

#[derive(Args, Deserialize, Clone, Debug)]
#[serde(rename_all(deserialize = "kebab-case"))]
struct CliArgs {
    /// Underlying database
    #[arg(long)]
    database: CliDatabase,

    /// Hasher used for chunks
    #[arg(long)]
    hasher: CliHasher,

    /// Chunking algorithm name
    #[arg(long, value_name = "NAME", help = chunker_help())]
    chunker: String,

    /// QuickCDC minimum jump size in KB; zero disables this jump
    #[arg(long)]
    #[serde(default)]
    quick_jump: Option<usize>,

    /// QuickCDC mask-bit adjustment around the target size
    #[arg(long, default_value_t = 1)]
    #[serde(default = "default_quick_normalization")]
    quick_normalization: u8,

    /// Disable QuickCDC jumps based on previously seen chunks
    #[arg(long)]
    #[serde(default)]
    quick_no_duplicate_jumps: bool,

    /// Mode of operation for SeqCDC algorithm (required with '--chunker seq'; or use 'seq-inc'/'seq-dec')
    #[arg(long, required_if_eq("chunker", "seq"), value_name = "MODE")]
    #[serde(default, alias = "seq_mode")]
    seq_mode: Option<SeqOperationMode>,

    /// Minimum chunk size (in KB)
    #[arg(long, value_name = "MIN_CHUNK_SIZE")]
    min: usize,

    /// Average chunk size (in KB)
    #[arg(long, value_name = "AVG_CHUNK_SIZE")]
    avg: usize,

    /// Maximum chunk size (in KB)
    #[arg(long, value_name = "MAX_CHUNK_SIZE")]
    max: usize,

    /// Path to folder where report should be saved
    #[arg(long)]
    report_path: PathBuf,
}

#[derive(Parser, Debug)]
#[command(version, about)]
pub struct Cli {
    /// Path to a config (exclusive)
    #[arg(long, exclusive = true)]
    config: Option<PathBuf>,

    #[command(flatten)]
    args: Option<CliArgs>,

    #[command(subcommand)]
    commands: Commands,
}

#[derive(Subcommand, Deserialize, Debug)]
#[serde(rename_all(deserialize = "kebab-case"))]
#[serde(rename_all_fields(deserialize = "kebab-case"))]
enum Commands {
    /// Conduct some amount of measurements
    Measure {
        /// Path to dataset to test on
        #[arg(long)]
        dataset_path: String,

        /// Name of the dataset
        #[arg(long)]
        dataset_name: String,

        #[arg(long)]
        /// How many measurements to conduct
        count: usize,

        #[arg(long, default_value = "true")]
        /// Whether the system has to be cleaned up after each measurement
        cleanup: bool,

        #[arg(long)]
        /// Paths to data that would fill the database
        fill_paths: Option<Vec<String>>,

        #[arg(long)]
        /// Adjustment factor for chunk distribution.
        /// Chunks smaller than this will be grouped together.
        adjustment: Option<usize>,
    },

    /// Calculate dedup ratio, appending the result to dedup-ratio.csv in the report path
    DedupRatio {
        /// Path to dataset to test on
        #[arg(long)]
        dataset_path: String,

        /// Name of the dataset
        #[arg(long)]
        dataset_name: String,
    },

    /// Run a configuration from file
    RunConfig,
}

#[derive(Deserialize)]
struct Config {
    args: CliArgs,
    command: Commands,
}

impl Cli {
    pub fn start(&self) -> io::Result<()> {
        if self.config.is_some() {
            self.parse_config()
        } else {
            self.parse_cli_args()
        }
    }

    fn parse_cli_args(&self) -> io::Result<()> {
        let Some(args) = self.args.as_ref() else {
            let msg = "Missing CLI arguments: provide --config <PATH> or chunking options";
            return Err(io::Error::new(io::ErrorKind::InvalidInput, msg));
        };
        let commands = &self.commands;

        if !args.report_path.is_dir() {
            let msg = "Report path is not a directory";
            return Err(io::Error::new(io::ErrorKind::InvalidInput, msg));
        }

        Self::choose_hasher(args, commands)
    }

    fn parse_config(&self) -> io::Result<()> {
        let path = self.config.as_ref().unwrap();
        let toml = std::fs::read_to_string(path)?;

        let config = toml::from_str::<Config>(&toml).map_err(io::Error::other)?;

        if !config.args.report_path.is_dir() {
            let msg = "Report path is not a directory";
            return Err(io::Error::new(io::ErrorKind::InvalidInput, msg));
        }

        Self::choose_hasher(&config.args, &config.command)
    }

    fn choose_hasher(args: &CliArgs, commands: &Commands) -> io::Result<()> {
        match args.hasher {
            CliHasher::Sha256 => {
                Cli::choose_database(args, commands, Sha256Hasher::default().into())
            }
            CliHasher::Simple => Cli::choose_database(args, commands, SimpleHasher.into()),
        }
    }

    fn choose_database<Hash: ChunkHash>(
        args: &CliArgs,
        command: &Commands,
        hasher: Box<dyn Hasher<Hash = Hash>>,
    ) -> io::Result<()> {
        match args.database {
            CliDatabase::Hashmap => {
                let fixture = CDCFixture::new(HashMap::default(), hasher);
                Cli::execute_command(args, command, fixture)
            }
        }
    }

    fn execute_command<B, Hash>(
        args: &CliArgs,
        command: &Commands,
        mut fixture: CDCFixture<B, Hash>,
    ) -> io::Result<()>
    where
        B: IterableDatabase<Hash, DataContainer<()>>,
        Hash: ChunkHash,
    {
        let chunker = get_chunker(args)?;

        match command {
            Commands::Measure {
                dataset_path,
                dataset_name,
                count,
                cleanup,
                fill_paths,
                adjustment,
            } => {
                let dataset = measurement_dataset(dataset_path, dataset_name)?;

                let mut distributions = Vec::with_capacity(*count);
                let adjustment = adjustment.unwrap_or(1000);

                let mut measurements = Vec::with_capacity(*count);

                if *cleanup {
                    for _ in 0..*count {
                        fixture.fs.clear_database()?;
                        Self::fill_with(&mut fixture, &chunker, fill_paths)?;

                        let measurement = fixture.measure(&dataset, chunker.clone())?;
                        distributions.push(fixture.size_distribution(adjustment));

                        measurements.push(measurement)
                    }
                } else {
                    Self::fill_with(&mut fixture, &chunker, fill_paths)?;

                    for _ in 0..*count {
                        let measurement = fixture.measure(&dataset, chunker.clone())?;
                        distributions.push(fixture.size_distribution(adjustment));
                        measurements.push(measurement)
                    }
                };

                let measurement_path = args.report_path.join("report.csv");

                for measurement in measurements {
                    measurement.write_to_csv(&measurement_path)?;
                }

                for (index, distribution) in distributions.into_iter().enumerate() {
                    let pairs = distribution.into_iter().collect::<Vec<(usize, u32)>>();

                    let file_name = format!("distribution.{index}.json");
                    let path = args.report_path.join(file_name);

                    let mut writer = io::BufWriter::new(std::fs::File::create(path)?);
                    serde_json::to_writer(&mut writer, &pairs)?;
                }
            }

            Commands::DedupRatio {
                dataset_path,
                dataset_name,
            } => {
                let dataset = measurement_dataset(dataset_path, dataset_name)?;
                let report = args.report_path.join("dedup-ratio.csv");
                let dataset_path = Path::new(dataset_path);
                let dataset_handle = Handle::from_path(dataset_path)?;
                // Fail before the measurement if the report already leads to the dataset.
                if report.exists() {
                    open_report(&report, dataset_path, &dataset_handle)?;
                }

                let measurement = fixture.measure(&dataset, chunker)?;
                // The path may have changed during the measurement, so check the file again.
                let report = open_report(&report, dataset_path, &dataset_handle)?;
                measurement.append_to_csv(report)?
            }

            Commands::RunConfig => println!("should choose another command"),
        };

        Ok(())
    }

    fn fill_with<B, Hash>(
        fixture: &mut CDCFixture<B, Hash>,
        chunker: &ChunkerRef,
        fill_paths: &Option<Vec<String>>,
    ) -> io::Result<()>
    where
        B: IterableDatabase<Hash, DataContainer<()>>,
        Hash: ChunkHash,
    {
        if let Some(fill_paths) = fill_paths {
            for fill_path in fill_paths {
                let mut reader = io::BufReader::new(std::fs::File::open(fill_path)?);

                fixture.fill_with(&mut reader, chunker.clone())?
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_report_linked_to_the_dataset_after_the_first_check_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let (report, dataset) = (dir.path().join("report.csv"), dir.path().join("input"));
        std::fs::write(&dataset, "data").unwrap();
        let handle = Handle::from_path(&dataset).unwrap();

        open_report(&report, &dataset, &handle).unwrap();
        std::fs::remove_file(&report).unwrap();
        std::fs::hard_link(&dataset, &report).unwrap();

        let error = open_report(&report, &dataset, &handle).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(std::fs::read(&dataset).unwrap(), b"data");
    }
}
