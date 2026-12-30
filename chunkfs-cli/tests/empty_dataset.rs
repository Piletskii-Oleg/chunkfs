use std::fs;
use std::process::Command;

fn assert_empty_dataset_rejected(command: &str, extra_args: &[&str]) {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("input.bin");
    fs::write(&input, []).unwrap();
    let reports = dir.path().join("reports");
    fs::create_dir(&reports).unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_chunkfscli"))
        .current_dir(dir.path())
        .args([
            "--database",
            "hashmap",
            "--hasher",
            "sha256",
            "--chunker",
            "fixed-size",
            "--min",
            "1",
            "--avg",
            "4",
            "--max",
            "16",
            "--report-path",
            "reports",
            command,
            "--dataset-path",
            "input.bin",
            "--dataset-name",
            "sample",
        ])
        .args(extra_args)
        .output()
        .unwrap();

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(
        stderr.contains("input.bin") && stderr.contains("empty"),
        "{stderr}"
    );
    assert!(fs::read_dir(reports).unwrap().next().is_none());
}

#[test]
fn measure_rejects_empty_dataset() {
    assert_empty_dataset_rejected("measure", &["--count", "1"]);
}

#[test]
fn dedup_ratio_rejects_empty_dataset() {
    assert_empty_dataset_rejected("dedup-ratio", &[]);
}
