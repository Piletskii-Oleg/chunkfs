use std::path::Path;
use std::process::{Command, Output};

fn dedup_ratio(dir: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_chunkfscli"))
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
            "8",
            "--max",
            "64",
            "--report-path",
        ])
        .arg(dir.join("report"))
        .args(["dedup-ratio", "--dataset-path"])
        .arg(dir.join("input"))
        .args(["--dataset-name", "dedup"])
        .output()
        .unwrap()
}

#[test]
fn dedup_ratio_appends_its_report_to_a_file_in_the_report_directory() {
    let dir = std::env::temp_dir().join(format!("chunkfs-dedup-ratio-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("report")).unwrap();
    let data: Vec<u8> = (0..100_003).map(|i| (i % 251) as u8).collect();
    std::fs::write(dir.join("input"), data).unwrap();

    for _ in 0..2 {
        let output = dedup_ratio(&dir);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{stderr}");
    }

    let report = std::fs::read_to_string(dir.join("report/dedup-ratio.csv")).unwrap();
    let lines: Vec<&str> = report.lines().collect();
    assert_eq!(lines.len(), 3, "a header and one row per run:\n{report}");
    assert!(lines[0].contains("dedup_ratio"), "{report}");
    assert!(
        lines[1..].iter().all(|line| line.contains("dedup")),
        "{report}"
    );

    std::fs::remove_dir_all(dir).unwrap();
}
