use engine_rdd::{Rdd, RddStorageLevel};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

fn disk_cache_directories(rdd_id: u64) -> Vec<std::path::PathBuf> {
    let prefix = format!("spark-rust-rdd-disk-cache-{}-{rdd_id}-", std::process::id());
    std::fs::read_dir(std::env::temp_dir())
        .expect("read temp directory")
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with(&prefix))
        })
        .collect()
}

#[test]
fn persist_disk_is_lazy_shared_by_aliases_and_unpersist_recomputes() {
    let evaluations = Arc::new(AtomicUsize::new(0));
    let evaluations_in_map = Arc::clone(&evaluations);
    let source = Rdd::parallelize(vec![1_i32, 2, 3, 4], 2)
        .expect("source RDD")
        .map(move |value| {
            evaluations_in_map.fetch_add(1, Ordering::SeqCst);
            value * 10
        });
    let rdd_id = source.id();
    assert!(disk_cache_directories(rdd_id).is_empty());

    let persisted = source.persist_disk().expect("persist disk cache");
    assert_eq!(persisted.get_storage_level(), RddStorageLevel::DiskOnly);
    assert_eq!(source.get_storage_level(), RddStorageLevel::DiskOnly);
    assert_eq!(evaluations.load(Ordering::SeqCst), 0);
    let directories = disk_cache_directories(rdd_id);
    assert_eq!(directories.len(), 1);
    assert_eq!(
        std::fs::read_dir(&directories[0])
            .expect("read empty cache")
            .count(),
        0
    );

    assert_eq!(
        persisted.collect().expect("materialize disk cache"),
        [10, 20, 30, 40]
    );
    assert_eq!(evaluations.load(Ordering::SeqCst), 4);
    assert_eq!(
        std::fs::read_dir(&directories[0])
            .expect("read cached parts")
            .count(),
        2
    );
    assert_eq!(
        source.collect().expect("read through source alias"),
        [10, 20, 30, 40]
    );
    assert_eq!(evaluations.load(Ordering::SeqCst), 4);

    source.unpersist().expect("unpersist through source alias");
    assert_eq!(source.get_storage_level(), RddStorageLevel::None);
    assert_eq!(persisted.get_storage_level(), RddStorageLevel::None);
    assert!(
        !directories[0].exists(),
        "unpersist removes local partition files"
    );

    assert_eq!(
        persisted.collect().expect("recompute after unpersist"),
        [10, 20, 30, 40]
    );
    assert_eq!(evaluations.load(Ordering::SeqCst), 8);
    assert!(disk_cache_directories(rdd_id).is_empty());
}
