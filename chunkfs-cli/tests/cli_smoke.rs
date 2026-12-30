use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use chunkfs::chunkers::ChunkerRegistry;

fn binary() -> Command {
    Command::new(env!("CARGO_BIN_EXE_chunkfscli"))
}

fn write_sample_file(dir: &Path, name: &str) -> PathBuf {
    let path = dir.join(name);
    let data: Vec<u8> = (0..65_536).map(|i| ((i * 31 + 17) % 251) as u8).collect();
    fs::write(&path, data).unwrap();
    path
}

#[test]
fn help_documents_chunker_flag_and_available_names() {
    let output = binary().arg("--help").output().unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let help = String::from_utf8(output.stdout).unwrap();
    let usage_line = help.lines().next().unwrap_or_default();
    assert!(
        usage_line.contains("--chunker <NAME>"),
        "expected --chunker <NAME> in Usage line:\n{help}"
    );
    for name in ChunkerRegistry::list() {
        assert!(
            help.contains(name),
            "expected chunker '{name}' in --help:\n{help}"
        );
    }

    // `run-config --help` Options section should not advertise `--chunker`.
    let rc_out = binary().args(["run-config", "--help"]).output().unwrap();
    assert!(rc_out.status.success());
    let rc_help = String::from_utf8(rc_out.stdout).unwrap();
    let rc_options = rc_help.split("Options:").nth(1).unwrap_or_default();
    assert!(
        !rc_options.contains("--chunker"),
        "`run-config --help` Options should not advertise --chunker:\n{rc_help}"
    );
}

#[test]
fn measure_valid_chunkers_and_seq_mode_compatibility() {
    let dir = tempfile::tempdir().unwrap();
    let input = write_sample_file(dir.path(), "sample.bin");

    let cases: &[(&str, &str, &[&str], &str)] = &[
        ("sha256", "fast", &[], "FastCDC"),
        ("simple", "fixed", &[], "Fixed size chunking"),
        ("sha256", "seq", &["--seq-mode", "increasing"], "Increasing"),
        ("sha256", "seq", &["--seq-mode", "decreasing"], "Decreasing"),
        ("sha256", "seq-inc", &[], "Increasing"),
        ("sha256", "seq-dec", &[], "Decreasing"),
    ];

    for (idx, &(hasher, chunker, extra, expected_marker)) in cases.iter().enumerate() {
        let report_dir = dir.path().join(format!("rep-{idx}"));
        fs::create_dir_all(&report_dir).unwrap();

        let output = binary()
            .args([
                "--database",
                "hashmap",
                "--hasher",
                hasher,
                "--chunker",
                chunker,
            ])
            .args(extra)
            .args(["--min", "2", "--avg", "4", "--max", "16", "--report-path"])
            .arg(&report_dir)
            .args(["measure", "--dataset-path"])
            .arg(&input)
            .args(["--dataset-name", "smoke", "--count", "1"])
            .output()
            .unwrap();

        assert!(
            output.status.success(),
            "chunker={chunker} extra={extra:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let csv = fs::read_to_string(report_dir.join("report.csv")).unwrap();
        assert!(
            csv.contains(expected_marker),
            "expected '{expected_marker}' in report for {chunker}, got:\n{csv}"
        );
    }
}

#[test]
fn dedup_ratio_valid_chunker_succeeds() {
    let dir = tempfile::tempdir().unwrap();
    let input = write_sample_file(dir.path(), "sample.bin");
    let report_dir = dir.path().join("report");
    fs::create_dir_all(&report_dir).unwrap();

    let output = binary()
        .args([
            "--database",
            "hashmap",
            "--hasher",
            "sha256",
            "--chunker",
            "rabin",
            "--min",
            "2",
            "--avg",
            "4",
            "--max",
            "16",
            "--report-path",
        ])
        .arg(&report_dir)
        .args(["dedup-ratio", "--dataset-path"])
        .arg(&input)
        .args(["--dataset-name", "dedup-smoke"])
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let csv = fs::read_to_string(report_dir.join("dedup-ratio.csv")).unwrap();
    assert!(csv.contains("RabinCDC"));
    assert!(csv.contains("dedup-smoke"));
}

#[test]
fn unknown_and_missing_chunker_exit_nonzero_with_available_list() {
    let dir = tempfile::tempdir().unwrap();
    let input = write_sample_file(dir.path(), "sample.bin");

    let output = binary()
        .args([
            "--database",
            "hashmap",
            "--hasher",
            "sha256",
            "--chunker",
            "nope",
            "--min",
            "2",
            "--avg",
            "4",
            "--max",
            "16",
            "--report-path",
        ])
        .arg(dir.path())
        .args(["measure", "--dataset-path"])
        .arg(&input)
        .args(["--dataset-name", "smoke", "--count", "1"])
        .output()
        .unwrap();

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!stderr.contains("panicked"), "unexpected panic:\n{stderr}");
    assert!(stderr.contains("nope"), "stderr:\n{stderr}");
    for name in ChunkerRegistry::list() {
        assert!(
            stderr.contains(name),
            "expected available chunker '{name}' in stderr:\n{stderr}"
        );
    }

    // Same validation on `dedup-ratio` — fails cleanly before opening the dataset.
    let missing_dataset = dir.path().join("does-not-exist.bin");
    let dedup_unknown = binary()
        .args([
            "--database",
            "hashmap",
            "--hasher",
            "sha256",
            "--chunker",
            "nope-dedup",
            "--min",
            "2",
            "--avg",
            "4",
            "--max",
            "16",
            "--report-path",
        ])
        .arg(dir.path())
        .args(["dedup-ratio", "--dataset-path"])
        .arg(&missing_dataset)
        .args(["--dataset-name", "smoke"])
        .output()
        .unwrap();
    assert!(!dedup_unknown.status.success());
    let dedup_stderr = String::from_utf8_lossy(&dedup_unknown.stderr);
    assert!(!dedup_stderr.contains("panicked"));
    assert!(dedup_stderr.contains("nope-dedup"));
    for name in ChunkerRegistry::list() {
        assert!(dedup_stderr.contains(name));
    }

    // Missing `--chunker` fails cleanly via clap mentioning `--chunker`.
    let missing_chunker = binary()
        .args([
            "--database",
            "hashmap",
            "--hasher",
            "sha256",
            "--min",
            "2",
            "--avg",
            "4",
            "--max",
            "16",
            "--report-path",
        ])
        .arg(dir.path())
        .args(["measure", "--dataset-path"])
        .arg(&input)
        .args(["--dataset-name", "smoke", "--count", "1"])
        .output()
        .unwrap();
    assert!(!missing_chunker.status.success());
    let missing_stderr = String::from_utf8_lossy(&missing_chunker.stderr);
    assert!(!missing_stderr.contains("panicked"));
    assert!(
        missing_stderr.contains("--chunker"),
        "stderr:\n{missing_stderr}"
    );
}

#[test]
fn config_file_valid_unknown_and_invalid_sizes() {
    let dir = tempfile::tempdir().unwrap();
    let input = write_sample_file(dir.path(), "sample.bin");
    let report_dir = dir.path().join("report");
    fs::create_dir_all(&report_dir).unwrap();

    let valid_cfg = dir.path().join("valid.toml");
    fs::write(
        &valid_cfg,
        format!(
            r#"[args]
database = "hashmap"
hasher = "sha256"
chunker = "ultra"
min = 2
avg = 4
max = 16
report-path = {:?}

[command.measure]
dataset-path = {:?}
dataset-name = "cfg-smoke"
count = 1
cleanup = true
"#,
            report_dir, input
        ),
    )
    .unwrap();

    let ok_out = binary()
        .args(["--config"])
        .arg(&valid_cfg)
        .arg("run-config")
        .output()
        .unwrap();
    assert!(
        ok_out.status.success(),
        "valid config failed: {}",
        String::from_utf8_lossy(&ok_out.stderr)
    );
    let csv = fs::read_to_string(report_dir.join("report.csv")).unwrap();
    assert!(csv.contains("UltraCDC"));

    // Passing `--chunker` together with `--config ... run-config` must be rejected.
    let rejected_override = binary()
        .args(["--config"])
        .arg(&valid_cfg)
        .args(["run-config", "--chunker", "nope"])
        .output()
        .unwrap();
    assert!(
        !rejected_override.status.success(),
        "expected `--config ... run-config --chunker nope` to fail"
    );

    // Direct `seq-dec` in TOML config works without `seq-mode`.
    let seq_dec_report_dir = dir.path().join("report-seq-dec");
    fs::create_dir_all(&seq_dec_report_dir).unwrap();
    let seq_dec_cfg = dir.path().join("seq-dec.toml");
    fs::write(
        &seq_dec_cfg,
        format!(
            r#"[args]
database = "hashmap"
hasher = "sha256"
chunker = "seq-dec"
min = 2
avg = 4
max = 16
report-path = {:?}

[command.measure]
dataset-path = {:?}
dataset-name = "cfg-seq-dec"
count = 1
cleanup = true
"#,
            seq_dec_report_dir, input
        ),
    )
    .unwrap();
    let seq_dec_out = binary()
        .args(["--config"])
        .arg(&seq_dec_cfg)
        .arg("run-config")
        .output()
        .unwrap();
    assert!(
        seq_dec_out.status.success(),
        "seq-dec config failed: {}",
        String::from_utf8_lossy(&seq_dec_out.stderr)
    );
    let seq_dec_csv = fs::read_to_string(seq_dec_report_dir.join("report.csv")).unwrap();
    assert!(seq_dec_csv.contains("Decreasing"));

    // `seq` with kebab-case `seq-mode` in TOML config continues to work.
    let seq_report_dir = dir.path().join("report-seq");
    fs::create_dir_all(&seq_report_dir).unwrap();
    let seq_cfg = dir.path().join("seq.toml");
    fs::write(
        &seq_cfg,
        format!(
            r#"[args]
database = "hashmap"
hasher = "sha256"
chunker = "seq"
seq-mode = "decreasing"
min = 2
avg = 4
max = 16
report-path = {:?}

[command.measure]
dataset-path = {:?}
dataset-name = "cfg-seq"
count = 1
cleanup = true
"#,
            seq_report_dir, input
        ),
    )
    .unwrap();
    let seq_out = binary()
        .args(["--config"])
        .arg(&seq_cfg)
        .arg("run-config")
        .output()
        .unwrap();
    assert!(
        seq_out.status.success(),
        "seq config failed: {}",
        String::from_utf8_lossy(&seq_out.stderr)
    );
    let seq_csv = fs::read_to_string(seq_report_dir.join("report.csv")).unwrap();
    assert!(seq_csv.contains("Decreasing"));

    let bad_cfg = dir.path().join("invalid.toml");
    fs::write(
        &bad_cfg,
        format!(
            r#"[args]
database = "hashmap"
hasher = "sha256"
chunker = "nope-cfg"
min = 2
avg = 4
max = 16
report-path = {:?}

[command.measure]
dataset-path = {:?}
dataset-name = "cfg-bad"
count = 1
cleanup = true
"#,
            report_dir, input
        ),
    )
    .unwrap();
    let bad_out = binary()
        .args(["--config"])
        .arg(&bad_cfg)
        .arg("run-config")
        .output()
        .unwrap();
    assert!(!bad_out.status.success());
    let stderr = String::from_utf8_lossy(&bad_out.stderr);
    assert!(!stderr.contains("panicked"), "unexpected panic:\n{stderr}");
    assert!(stderr.contains("nope-cfg"), "stderr:\n{stderr}");
    for name in ChunkerRegistry::list() {
        assert!(
            stderr.contains(name),
            "expected available chunker '{name}' in stderr:\n{stderr}"
        );
    }

    // Invalid sizes in TOML config fail cleanly without panicking.
    for (idx, (min, avg, max)) in [(16, 8, 32), (0, 4, 16)].into_iter().enumerate() {
        let bad_sizes_cfg = dir.path().join(format!("bad-sizes-{idx}.toml"));
        fs::write(
            &bad_sizes_cfg,
            format!(
                r#"[args]
database = "hashmap"
hasher = "sha256"
chunker = "fast"
min = {min}
avg = {avg}
max = {max}
report-path = {:?}

[command.measure]
dataset-path = {:?}
dataset-name = "cfg-bad-sizes"
count = 1
cleanup = true
"#,
                report_dir, input
            ),
        )
        .unwrap();
        let bad_sizes_out = binary()
            .args(["--config"])
            .arg(&bad_sizes_cfg)
            .arg("run-config")
            .output()
            .unwrap();
        assert!(!bad_sizes_out.status.success());
        let bad_sizes_err = String::from_utf8_lossy(&bad_sizes_out.stderr);
        assert!(
            !bad_sizes_err.contains("panicked"),
            "unexpected panic:\n{bad_sizes_err}"
        );
    }
}

#[test]
fn seq_mode_with_non_seq_chunker_fails_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let input = write_sample_file(dir.path(), "sample.bin");

    let seq_mismatch = binary()
        .args([
            "--database",
            "hashmap",
            "--hasher",
            "sha256",
            "--chunker",
            "rabin",
            "--seq-mode",
            "decreasing",
            "--min",
            "2",
            "--avg",
            "4",
            "--max",
            "16",
            "--report-path",
        ])
        .arg(dir.path())
        .args(["measure", "--dataset-path"])
        .arg(&input)
        .args(["--dataset-name", "bad-seq-mode", "--count", "1"])
        .output()
        .unwrap();
    assert!(!seq_mismatch.status.success());
    let stderr = String::from_utf8_lossy(&seq_mismatch.stderr);
    assert!(!stderr.contains("panicked"), "unexpected panic:\n{stderr}");
    assert!(stderr.contains("--seq-mode"), "stderr:\n{stderr}");
}

#[cfg(target_pointer_width = "64")]
#[test]
fn quick_custom_normalization_bypasses_default_registry_limit_and_default_reports_invalid_config() {
    let dir = tempfile::tempdir().unwrap();
    let input = write_sample_file(dir.path(), "sample.bin");
    let report_dir = dir.path().join("report-quick");
    fs::create_dir_all(&report_dir).unwrap();

    // 8_796_093_022_208 KB == 2^53 bytes: fits with `--quick-normalization 0`,
    // but overflows the 53-bit Rabin fingerprint with the default normalization of 1.
    let ok_out = binary()
        .args([
            "--database",
            "hashmap",
            "--hasher",
            "sha256",
            "--chunker",
            "quick",
            "--quick-normalization",
            "0",
            "--min",
            "1",
            "--avg",
            "8796093022208",
            "--max",
            "8796093022208",
            "--report-path",
        ])
        .arg(&report_dir)
        .args(["measure", "--dataset-path"])
        .arg(&input)
        .args(["--dataset-name", "quick-53bit", "--count", "1"])
        .output()
        .unwrap();
    assert!(
        ok_out.status.success(),
        "expected --quick-normalization 0 with 2^53 avg/max to succeed, stderr:\n{}",
        String::from_utf8_lossy(&ok_out.stderr)
    );
    let csv = fs::read_to_string(report_dir.join("report.csv")).unwrap();
    assert!(csv.contains("QuickCDC"));
    assert!(csv.contains("quick-53bit"));

    // Without custom QuickCDC flags, this goes through ChunkerRegistry::get("quick", ...)
    // and exercises RegistryError::InvalidConfig cleanly without panicking.
    let err_out = binary()
        .args([
            "--database",
            "hashmap",
            "--hasher",
            "sha256",
            "--chunker",
            "quick",
            "--min",
            "1",
            "--avg",
            "8796093022208",
            "--max",
            "8796093022208",
            "--report-path",
        ])
        .arg(&report_dir)
        .args(["measure", "--dataset-path"])
        .arg(&input)
        .args(["--dataset-name", "quick-invalid", "--count", "1"])
        .output()
        .unwrap();
    assert!(!err_out.status.success());
    let stderr = String::from_utf8_lossy(&err_out.stderr);
    assert!(!stderr.contains("panicked"), "unexpected panic:\n{stderr}");
    assert!(
        stderr.contains("normalized mask must fit the 53-bit Rabin fingerprint"),
        "expected RegistryError::InvalidConfig message, got:\n{stderr}"
    );
}
