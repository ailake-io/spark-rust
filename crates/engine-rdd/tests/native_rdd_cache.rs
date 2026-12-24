use engine_rdd::{Rdd, RddStorageLevel};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn cache_reuses_materialized_partitions_and_unpersist_recomputes_them() {
    let evaluations = Arc::new(AtomicUsize::new(0));
    let evaluations_in_map = Arc::clone(&evaluations);
    let cached = Rdd::parallelize(vec![1, 2, 3, 4], 2)
        .expect("source RDD")
        .map(move |value| {
            evaluations_in_map.fetch_add(1, Ordering::SeqCst);
            value * 10
        })
        .cache();

    assert_eq!(cached.get_storage_level(), RddStorageLevel::MemoryOnly);
    assert_eq!(
        cached.collect().expect("first collect"),
        vec![10, 20, 30, 40]
    );
    assert_eq!(evaluations.load(Ordering::SeqCst), 4);

    assert_eq!(
        cached.collect().expect("cached collect"),
        vec![10, 20, 30, 40]
    );
    assert_eq!(
        evaluations.load(Ordering::SeqCst),
        4,
        "cached partitions should not rerun their parent lineage"
    );

    cached.unpersist().expect("unpersist");
    assert_eq!(cached.get_storage_level(), RddStorageLevel::None);
    assert_eq!(
        cached.collect().expect("collect after unpersist"),
        vec![10, 20, 30, 40]
    );
    assert_eq!(evaluations.load(Ordering::SeqCst), 8);
}

#[test]
fn persist_uses_the_same_local_memory_cache_as_cache() {
    let evaluations = Arc::new(AtomicUsize::new(0));
    let evaluations_in_map = Arc::clone(&evaluations);
    let persisted = Rdd::parallelize(vec![1, 2, 3], 2)
        .expect("source RDD")
        .map(move |value| {
            evaluations_in_map.fetch_add(1, Ordering::SeqCst);
            value * 10
        })
        .persist();

    assert_eq!(persisted.get_storage_level(), RddStorageLevel::MemoryOnly);
    assert_eq!(
        persisted.collect().expect("first collect"),
        vec![10, 20, 30]
    );
    assert_eq!(
        persisted.collect().expect("cached collect"),
        vec![10, 20, 30]
    );
    assert_eq!(evaluations.load(Ordering::SeqCst), 3);

    persisted.unpersist().expect("unpersist");
    assert_eq!(persisted.get_storage_level(), RddStorageLevel::None);
    assert_eq!(
        persisted.collect().expect("collect after unpersist"),
        vec![10, 20, 30]
    );
    assert_eq!(evaluations.load(Ordering::SeqCst), 6);
}

#[test]
fn cache_state_and_materialized_partitions_are_shared_with_source_aliases() {
    let evaluations = Arc::new(AtomicUsize::new(0));
    let evaluations_by_map = Arc::clone(&evaluations);
    let source = Rdd::parallelize(vec![1, 2, 3, 4], 2)
        .expect("source RDD")
        .map(move |value| {
            evaluations_by_map.fetch_add(1, Ordering::SeqCst);
            value * 10
        });
    let cached = source.cache();

    assert_eq!(source.get_storage_level(), RddStorageLevel::MemoryOnly);
    assert_eq!(
        source.collect().expect("collect through source alias"),
        [10, 20, 30, 40]
    );
    assert_eq!(
        cached.collect().expect("collect through cache alias"),
        [10, 20, 30, 40]
    );
    assert_eq!(evaluations.load(Ordering::SeqCst), 4);

    source.unpersist().expect("unpersist through source alias");
    assert_eq!(cached.get_storage_level(), RddStorageLevel::None);
    assert_eq!(
        cached.collect().expect("recompute after alias unpersist"),
        [10, 20, 30, 40]
    );
    assert_eq!(evaluations.load(Ordering::SeqCst), 8);
}
