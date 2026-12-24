use engine_rdd::{Rdd, RddPartitioner};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

fn partitioned_pairs() -> Rdd<(i32, &'static str)> {
    Rdd::parallelize(vec![(1, "a"), (2, "b"), (1, "c"), (3, "d"), (2, "e")], 3)
        .expect("pair RDD")
        .partition_by(4)
        .expect("four-way hash partitioner")
}

#[test]
fn lookup_after_map_values_evaluates_only_the_selected_partition() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_map = Arc::clone(&calls);
    let mapped = partitioned_pairs().map_values(move |value| {
        calls_by_map.fetch_add(1, Ordering::SeqCst);
        value
    });

    assert_eq!(mapped.num_partitions(), 4);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(mapped.lookup(&2).expect("found key"), ["b", "e"]);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(mapped.lookup(&9).expect("missing key").is_empty());
    assert_eq!(calls.load(Ordering::SeqCst), 4);
}

#[test]
fn lookup_after_flat_map_values_and_filter_keeps_partition_pruning() {
    let map_calls = Arc::new(AtomicUsize::new(0));
    let map_calls_by_map = Arc::clone(&map_calls);
    let flat_calls = Arc::new(AtomicUsize::new(0));
    let flat_calls_by_map = Arc::clone(&flat_calls);
    let filter_calls = Arc::new(AtomicUsize::new(0));
    let filter_calls_by_map = Arc::clone(&filter_calls);

    let transformed = partitioned_pairs()
        .map_values(move |value| {
            map_calls_by_map.fetch_add(1, Ordering::SeqCst);
            value
        })
        .flat_map_values(move |value| {
            flat_calls_by_map.fetch_add(1, Ordering::SeqCst);
            vec![value.to_owned(), format!("{value}!")]
        })
        .filter(move |(_, value)| {
            filter_calls_by_map.fetch_add(1, Ordering::SeqCst);
            value.ends_with('!')
        });

    assert_eq!(transformed.num_partitions(), 4);
    assert_eq!(
        transformed.lookup(&2).expect("found key"),
        ["b!".to_owned(), "e!".to_owned()]
    );
    assert_eq!(map_calls.load(Ordering::SeqCst), 2);
    assert_eq!(flat_calls.load(Ordering::SeqCst), 2);
    assert_eq!(filter_calls.load(Ordering::SeqCst), 4);

    assert!(
        transformed
            .lookup(&9)
            .expect("missing key after transformations")
            .is_empty()
    );
    assert_eq!(map_calls.load(Ordering::SeqCst), 4);
    assert_eq!(flat_calls.load(Ordering::SeqCst), 4);
    assert_eq!(filter_calls.load(Ordering::SeqCst), 8);
}

#[test]
fn lookup_after_filter_keeps_partition_pruning_for_found_and_missing_keys() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_filter = Arc::clone(&calls);
    let filtered = partitioned_pairs().filter(move |(_, value)| {
        calls_by_filter.fetch_add(1, Ordering::SeqCst);
        *value != "e"
    });

    assert_eq!(filtered.lookup(&2).expect("found key"), ["b"]);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(filtered.lookup(&9).expect("missing key").is_empty());
    assert_eq!(calls.load(Ordering::SeqCst), 4);
}

#[test]
fn lookup_after_group_by_key_uses_the_combiner_partitioner() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_map = Arc::clone(&calls);
    let grouped = partitioned_pairs()
        .group_by_key()
        .map_values(move |values| {
            calls_by_map.fetch_add(1, Ordering::SeqCst);
            values
        });

    assert_eq!(grouped.lookup(&2).expect("found key"), [vec!["b", "e"]]);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(grouped.lookup(&9).expect("missing key").is_empty());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn lookup_after_repartition_and_sort_uses_the_hash_partitioner() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_map = Arc::clone(&calls);
    let sorted = partitioned_pairs()
        .repartition_and_sort_within_partitions(4, true)
        .expect("sorted partitioned RDD")
        .map_values(move |value| {
            calls_by_map.fetch_add(1, Ordering::SeqCst);
            value
        });

    assert_eq!(sorted.lookup(&2).expect("found key"), ["b", "e"]);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(sorted.lookup(&9).expect("missing key").is_empty());
    assert_eq!(calls.load(Ordering::SeqCst), 4);
}

#[test]
fn cache_keeps_partitioner_metadata_for_lookup() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_map = Arc::clone(&calls);
    let cached = partitioned_pairs()
        .map_values(move |value| {
            calls_by_map.fetch_add(1, Ordering::SeqCst);
            value
        })
        .cache();

    assert_eq!(cached.lookup(&2).expect("found key"), ["b", "e"]);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(cached.lookup(&9).expect("missing key").is_empty());
    assert_eq!(calls.load(Ordering::SeqCst), 4);
}

#[test]
fn lookup_on_zero_partition_group_by_key_returns_empty() {
    let zero_partitions = Rdd::parallelize(vec![(1, "a")], 1)
        .expect("source RDD")
        .group_by_key_with_partitions(0)
        .expect("zero-partition groupByKey")
        .group_by_key();

    assert_eq!(zero_partitions.num_partitions(), 0);
    assert!(zero_partitions.lookup(&1).expect("empty lookup").is_empty());
}

struct ByAbsoluteValueModuloThree;

impl RddPartitioner<i32> for ByAbsoluteValueModuloThree {
    fn num_partitions(&self) -> usize {
        3
    }

    fn get_partition(&self, key: &i32) -> usize {
        key.unsigned_abs() as usize % 3
    }
}

#[test]
fn lookup_uses_custom_rust_partitioner_metadata() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_map = Arc::clone(&calls);
    let partitioned = Rdd::parallelize(vec![(1, "a"), (-2, "b"), (4, "c"), (3, "d")], 2)
        .expect("pair RDD")
        .partition_by_partitioner(ByAbsoluteValueModuloThree)
        .expect("custom partitioner")
        .map_values(move |value| {
            calls_by_map.fetch_add(1, Ordering::SeqCst);
            value
        });

    assert_eq!(partitioned.lookup(&-2).expect("custom key lookup"), ["b"]);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(
        partitioned
            .lookup(&5)
            .expect("custom missing lookup")
            .is_empty()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}
