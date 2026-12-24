use engine_rdd::{Rdd, RddError};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

struct TestOutput(PathBuf);

impl TestOutput {
    fn new(label: &str) -> Self {
        static NEXT_OUTPUT_ID: AtomicUsize = AtomicUsize::new(0);
        let id = NEXT_OUTPUT_ID.fetch_add(1, Ordering::Relaxed);
        Self(std::env::temp_dir().join(format!(
            "spark-rust-save-text-{label}-{}-{id}",
            std::process::id()
        )))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestOutput {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn part_files(path: &Path) -> Vec<PathBuf> {
    let mut files: Vec<_> = fs::read_dir(path)
        .expect("output directory")
        .map(|entry| entry.expect("directory entry").path())
        .filter(|file| {
            file.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("part-"))
        })
        .collect();
    files.sort();
    files
}

#[test]
fn save_as_text_file_runs_each_partition_once_and_repeats_on_a_new_path() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_worker = Arc::clone(&calls);
    let source = Rdd::parallelize(vec!["a".to_owned(), "b".to_owned(), "c".to_owned()], 4)
        .expect("source RDD")
        .map_partitions(move |values| {
            calls_by_worker.fetch_add(1, Ordering::SeqCst);
            values
        });

    let first = TestOutput::new("first");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    source
        .save_as_text_file(first.path())
        .expect("save first output");
    let first_parts = part_files(first.path());
    assert_eq!(first_parts.len(), 4);
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    let contents: Vec<_> = first_parts
        .iter()
        .map(|path| fs::read_to_string(path).expect("part contents"))
        .collect();
    assert_eq!(contents, ["", "a\n", "b\n", "c\n"]);
    assert!(first.path().join("_SUCCESS").is_file());

    let second = TestOutput::new("second");
    source
        .save_as_text_file(second.path())
        .expect("save second output");
    assert_eq!(calls.load(Ordering::SeqCst), 8);
    assert_eq!(part_files(second.path()).len(), 4);
}

#[test]
fn save_as_text_file_visits_empty_partitions_and_rejects_existing_path_before_action() {
    let empty_calls = Arc::new(AtomicUsize::new(0));
    let empty_calls_by_worker = Arc::clone(&empty_calls);
    let empty = Rdd::<String>::parallelize(Vec::new(), 4)
        .expect("empty RDD")
        .map_partitions(move |values| {
            empty_calls_by_worker.fetch_add(1, Ordering::SeqCst);
            values
        });
    let empty_output = TestOutput::new("empty");
    empty
        .save_as_text_file(empty_output.path())
        .expect("save empty output");
    assert_eq!(empty_calls.load(Ordering::SeqCst), 4);
    let empty_parts = part_files(empty_output.path());
    assert_eq!(empty_parts.len(), 4);
    assert!(
        empty_parts
            .iter()
            .all(|path| fs::metadata(path).expect("empty part metadata").len() == 0)
    );

    let existing = TestOutput::new("existing");
    fs::create_dir_all(existing.path()).expect("existing directory");
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_worker = Arc::clone(&calls);
    let source = Rdd::parallelize(vec![1_i32, 2], 2)
        .expect("source RDD")
        .map(move |value| {
            calls_by_worker.fetch_add(1, Ordering::SeqCst);
            value
        });

    assert!(matches!(
        source.save_as_text_file(existing.path()),
        Err(RddError::Io(_))
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}
