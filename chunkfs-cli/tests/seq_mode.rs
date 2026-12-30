use std::fs;
use std::path::Path;
use std::process::{Command, Output};

fn run_config(dir: &Path, mode: &str) -> Output {
    let config = format!(
        r#"[args]
database = "hashmap"
hasher = "sha256"
chunker = "seq"
{mode}
min = 4
avg = 8
max = 16
report-path = "."

[command.measure]
dataset-path = "input"
dataset-name = "seq-test"
count = 1
cleanup = true
"#
    );
    fs::write(dir.join("config.toml"), config).unwrap();
    fs::write(dir.join("input"), [42; 32 * 1024]).unwrap();
    Command::new(env!("CARGO_BIN_EXE_chunkfscli"))
        .current_dir(dir)
        .args(["--config", "config.toml", "run-config"])
        .output()
        .unwrap()
}

#[test]
fn config_accepts_both_seq_modes() {
    for mode in ["increasing", "decreasing"] {
        let dir = tempfile::tempdir().unwrap();
        let output = run_config(dir.path(), &format!("seq-mode = \"{mode}\""));
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let report = fs::read_to_string(dir.path().join("report.csv")).unwrap();
        assert!(report.contains("SeqCDC"), "{report}");
        assert!(
            report.to_lowercase().contains(&format!("mode: {mode}")),
            "{report}"
        );
    }
}

#[test]
fn config_requires_seq_mode() {
    let dir = tempfile::tempdir().unwrap();
    let output = run_config(dir.path(), "");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(!dir.path().join("report.csv").exists());
    for expected in ["seq-mode", "increasing", "decreasing"] {
        assert!(stderr.contains(expected), "{stderr}");
    }
}
