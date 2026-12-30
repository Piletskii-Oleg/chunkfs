mod common;

use std::path::Path;
use std::process::{Command, Output};

use chunkfs::chunkers::ChunkerConfig;
use chunkfs::KB;
use common::workdir;

const CHUNKERS: [&str; 8] = [
    "super",
    "rabin",
    "seq",
    "ultra",
    "leap",
    "fixed-size",
    "fast",
    "quick",
];

fn binary() -> Command {
    Command::new(env!("CARGO_BIN_EXE_chunkfscli"))
}

fn measure(dir: &Path, chunker: &str, (min, avg, max): (&str, &str, &str)) -> Output {
    let mut command = binary();
    command.args([
        "--database",
        "hashmap",
        "--hasher",
        "sha256",
        "--chunker",
        chunker,
    ]);
    if chunker == "seq" {
        command.args(["--seq-mode", "increasing"]);
    }
    command
        .args(["--min", min, "--avg", avg, "--max", max, "--report-path"])
        .arg(dir.join("report"))
        .args(["measure", "--dataset-path"])
        .arg(dir.join("input"))
        .args(["--dataset-name", "sizes", "--count", "1"])
        .output()
        .unwrap()
}

fn assert_rejected(output: &Output, message: &str) {
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(
        stderr.contains(&format!("invalid chunk sizes (in bytes): {message}")),
        "{stderr}"
    );
    assert!(!stderr.contains("panicked"), "{stderr}");
}

#[test]
fn invalid_sizes_are_rejected_with_the_violated_bound_for_every_chunker() {
    let dir = workdir();
    let dir = dir.path();
    for chunker in CHUNKERS {
        for (sizes, message) in [
            (("8", "4", "16"), "min 8192 > avg 4096"),
            (("0", "8", "64"), "min must be greater than 0"),
            (("2", "64", "16"), "avg 65536 > max 16384"),
        ] {
            let output = measure(dir, chunker, sizes);
            assert_rejected(&output, message);
            assert!(!dir.join("report/report.csv").exists(), "{chunker}");
        }
    }
}

#[test]
fn sizes_that_overflow_usize_in_bytes_are_rejected() {
    let dir = workdir();
    let max = (usize::MAX / KB + 1).to_string();
    let output = measure(dir.path(), "rabin", ("2", "8", &max));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("chunk size exceeds usize"), "{stderr}");
}

#[test]
fn valid_sizes_are_measured_as_before() {
    let dir = workdir();
    let dir = dir.path();
    let output = measure(dir, "rabin", ("2", "8", "64"));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    let report = std::fs::read_to_string(dir.join("report/report.csv")).unwrap();
    assert!(report.contains("min: 2048"), "{report}");
}

#[test]
fn run_config_uses_valid_sizes_and_rejects_invalid_and_negative_ones() {
    let dir = workdir();
    let dir = dir.path();
    let run = |min: &str| {
        let config = format!(
            "[args]\ndatabase = \"hashmap\"\nhasher = \"sha256\"\nchunker = \"rabin\"\n\
             min = {min}\navg = 4\nmax = 16\nreport-path = {:?}\n\n\
             [command.measure]\ndataset-path = {:?}\ndataset-name = \"sizes\"\ncount = 1\ncleanup = true\n",
            dir.join("report"),
            dir.join("input"),
        );
        let path = dir.join("config.toml");
        std::fs::write(&path, config).unwrap();
        binary()
            .arg("--config")
            .arg(&path)
            .arg("run-config")
            .output()
            .unwrap()
    };
    assert_rejected(&run("8"), "min 8192 > avg 4096");
    assert!(!dir.join("report/report.csv").exists());
    let valid = run("2");
    let stderr = String::from_utf8_lossy(&valid.stderr);
    assert!(valid.status.success(), "{stderr}");
    let report = std::fs::read_to_string(dir.join("report/report.csv")).unwrap();
    assert!(
        report.contains("min: 2048, avg: 4096, max: 16384"),
        "{report}"
    );
    let negative = run("-1");
    let stderr = String::from_utf8_lossy(&negative.stderr);
    assert!(!negative.status.success(), "{stderr}");
    assert!(!stderr.contains("panicked"), "{stderr}");
}

#[test]
fn toml_reading_checks_the_bounds() {
    let valid: ChunkerConfig = toml::from_str("min = 2048\navg = 8192\nmax = 65536").unwrap();
    assert_eq!(valid, ChunkerConfig::new(2048, 8192, 65536).unwrap());
    assert!(toml::from_str::<ChunkerConfig>("min = -1\navg = 8192\nmax = 65536").is_err());
    let zero = toml::from_str::<ChunkerConfig>("min = 0\navg = 8192\nmax = 65536").unwrap_err();
    assert!(
        zero.to_string().contains("min must be greater than 0"),
        "{zero}"
    );
}
