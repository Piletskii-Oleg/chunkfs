mod common;

use std::path::Path;
use std::process::{Command, Output};

use common::workdir;

fn dedup_ratio(report_dir: &Path, dataset: &Path, name: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_chunkfscli"))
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
            "1",
            "--max",
            "1",
            "--report-path",
        ])
        .arg(report_dir)
        .args(["dedup-ratio", "--dataset-path"])
        .arg(dataset)
        .args(["--dataset-name", name])
        .output()
        .unwrap()
}

#[test]
fn dedup_ratio_appends_its_report_to_a_file_in_the_report_directory() {
    let dir = workdir();
    let (report_dir, dataset) = (dir.path().join("report"), dir.path().join("input"));
    std::fs::write(&dataset, [7; 4 * 1024]).unwrap();

    let names = ["four equal blocks", "name, with a comma"];
    for name in names {
        let output = dedup_ratio(&report_dir, &dataset, name);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{stderr}");
    }

    let mut report = csv::Reader::from_path(report_dir.join("dedup-ratio.csv")).unwrap();
    let headers = report.headers().unwrap().clone();
    let column = |name: &str| headers.iter().position(|header| header == name).unwrap();
    let (name, ratio) = (column("name"), column("dedup_ratio"));
    let rows: Vec<(String, f64)> = report
        .records()
        .map(|row| row.unwrap())
        .map(|row| (row[name].to_string(), row[ratio].parse().unwrap()))
        .collect();
    assert_eq!(rows, names.map(|name| (name.to_string(), 4.0)));
}

fn assert_dataset_is_kept(report_dir: &Path, dataset: &Path) {
    let before = std::fs::read(dataset).unwrap();
    let output = dedup_ratio(report_dir, dataset, "dedup");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    let report = report_dir.join("dedup-ratio.csv");
    for part in [
        report.to_str().unwrap(),
        dataset.to_str().unwrap(),
        "--report-path",
    ] {
        assert!(stderr.contains(part), "{part}: {stderr}");
    }
    assert!(std::fs::read(dataset).unwrap() == before, "dataset changed");
}

#[test]
fn a_report_path_equal_to_the_dataset_is_rejected() {
    let dir = workdir();
    let report_dir = dir.path().join("report");
    let dataset = report_dir.join("dedup-ratio.csv");
    std::fs::rename(dir.path().join("input"), &dataset).unwrap();
    assert_dataset_is_kept(&report_dir, &dataset);
}

#[test]
fn a_report_hard_linked_to_the_dataset_is_rejected() {
    let dir = workdir();
    let (report_dir, dataset) = (dir.path().join("report"), dir.path().join("input"));
    std::fs::hard_link(&dataset, report_dir.join("dedup-ratio.csv")).unwrap();
    assert_dataset_is_kept(&report_dir, &dataset);
}

#[cfg(unix)]
#[test]
fn a_report_symlinked_to_the_dataset_is_rejected() {
    let dir = workdir();
    let (report_dir, dataset) = (dir.path().join("report"), dir.path().join("input"));
    std::os::unix::fs::symlink(&dataset, report_dir.join("dedup-ratio.csv")).unwrap();
    assert_dataset_is_kept(&report_dir, &dataset);
}

#[cfg(unix)]
#[test]
fn a_write_only_report_is_appended_to() {
    use std::os::unix::fs::PermissionsExt;

    let dir = workdir();
    let (report_dir, dataset) = (dir.path().join("report"), dir.path().join("input"));
    let report = report_dir.join("dedup-ratio.csv");
    let set_mode = |mode| {
        std::fs::set_permissions(&report, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    std::fs::write(&report, "").unwrap();
    set_mode(0o200);

    let output = dedup_ratio(&report_dir, &dataset, "write-only");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");

    set_mode(0o600);
    let report = std::fs::read_to_string(&report).unwrap();
    assert_eq!(report.lines().count(), 2, "{report}");
}
