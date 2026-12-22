use super::*;

#[test]
fn reports_survive_failed_runs_and_detect_damage() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let history = root.join("history");
    fs::create_dir(&history).unwrap();
    assert!(verify(&history).is_err());
    let report = json!({"approval":"unproven","status":"coverage_gap"});
    record(root, &report).unwrap();
    record(root, &report).unwrap();
    assert_eq!(verify(&history).unwrap(), 1);
    let prior = fs::read(root.join("latest.json")).unwrap();
    let p = history.join(format!("{}.json", sha(&prior)));
    assert!(store(&p, b"", false).is_err());
    record(root, &json!({"approval":"unproven","status":"failed"})).unwrap();
    assert_eq!(verify(&history).unwrap(), 2);
    assert_eq!(fs::read(&p).unwrap(), prior);
    fs::write(root.join("latest.json"), b"{}").unwrap();
    assert!(verify(&history).is_err());
    record(root, &report).unwrap();
    fs::write(&p, b"{}").unwrap();
    assert!(verify(&history).is_err());
    assert!(record(root, &report).is_err());
}

#[test]
fn approval_cannot_be_inferred_from_reports() {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join("history")).unwrap();
    record(dir.path(), &json!({"approval":"approved"})).unwrap();
    assert!(verify(&dir.path().join("history")).is_err());
}

#[test]
fn overlapping_writers_are_excluded() {
    let dir = tempfile::tempdir().unwrap();
    let first = fs::File::open(dir.path()).unwrap();
    let second = fs::File::open(dir.path()).unwrap();
    first.try_lock().unwrap();
    assert!(second.try_lock().is_err());
    drop(first);
    second.try_lock().unwrap();
}
