use tempfile::TempDir;

/// A directory with an `input` dataset and an empty `report` directory.
pub fn workdir() -> TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("report")).unwrap();
    let data: Vec<u8> = (0..100_003).map(|i| (i % 251) as u8).collect();
    std::fs::write(dir.path().join("input"), data).unwrap();
    dir
}
