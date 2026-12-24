use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

fn partitioned_pairs() -> Rdd<(i32, String)> {
    let pairs = (1..=6)
        .map(|key| (key, format!("v{key}")))
        .collect::<Vec<_>>();
    Rdd::parallelize(pairs, 3)
        .expect("source RDD")
        .partition_by(3)
        .expect("partitioned source RDD")
}

fn assert_lookup_calls(
    result: Rdd<(i32, String)>,
    callbacks: &Arc<AtomicUsize>,
    preserves_partitioning: bool,
) {
    assert_eq!(result.num_partitions(), 3);
    assert_eq!(
        callbacks.load(Ordering::SeqCst),
        0,
        "transform should be lazy"
    );
    assert_eq!(result.lookup(&2).expect("lookup"), ["v2".to_owned()]);
    assert_eq!(
        callbacks.load(Ordering::SeqCst),
        if preserves_partitioning { 2 } else { 6 },
        "lookup should visit only the matching partition when metadata is preserved"
    );
}

#[test]
fn map_preserves_partitioning_only_when_requested() {
    for preserves_partitioning in [false, true] {
        let callbacks = Arc::new(AtomicUsize::new(0));
        let callbacks_in_map = Arc::clone(&callbacks);
        let mapped = partitioned_pairs().map_with_preserves_partitioning(
            move |pair| {
                callbacks_in_map.fetch_add(1, Ordering::SeqCst);
                pair
            },
            preserves_partitioning,
        );

        assert_lookup_calls(mapped, &callbacks, preserves_partitioning);
    }
}

#[test]
fn flat_map_preserves_partitioning_only_when_requested() {
    for preserves_partitioning in [false, true] {
        let callbacks = Arc::new(AtomicUsize::new(0));
        let callbacks_in_flat_map = Arc::clone(&callbacks);
        let mapped = partitioned_pairs().flat_map_with_preserves_partitioning(
            move |pair| {
                callbacks_in_flat_map.fetch_add(1, Ordering::SeqCst);
                std::iter::once(pair)
            },
            preserves_partitioning,
        );

        assert_lookup_calls(mapped, &callbacks, preserves_partitioning);
    }
}

#[test]
fn map_partitions_preserves_partitioning_only_when_requested() {
    for preserves_partitioning in [false, true] {
        let callbacks = Arc::new(AtomicUsize::new(0));
        let callbacks_in_map = Arc::clone(&callbacks);
        let mapped = partitioned_pairs().map_partitions_with_preserves_partitioning(
            move |rows| {
                callbacks_in_map.fetch_add(rows.len(), Ordering::SeqCst);
                rows
            },
            preserves_partitioning,
        );

        assert_lookup_calls(mapped, &callbacks, preserves_partitioning);
    }
}

#[test]
fn map_partitions_with_index_preserves_partitioning_only_when_requested() {
    for preserves_partitioning in [false, true] {
        let callbacks = Arc::new(AtomicUsize::new(0));
        let callbacks_in_map = Arc::clone(&callbacks);
        let mapped = partitioned_pairs().map_partitions_with_index_and_preserves_partitioning(
            move |_partition, rows| {
                callbacks_in_map.fetch_add(rows.len(), Ordering::SeqCst);
                rows
            },
            preserves_partitioning,
        );

        assert_lookup_calls(mapped, &callbacks, preserves_partitioning);
    }
}
