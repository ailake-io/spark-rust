use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn reduce_by_key_locally_reduces_duplicate_keys_and_empty_partitions() {
    let pairs = Rdd::parallelize(vec![(1, 1), (2, 2), (1, -4), (3, 6), (2, 5), (1, 4)], 4)
        .expect("pair RDD");
    let reduced = pairs
        .reduce_by_key_locally(|left, right| left + right)
        .expect("reduceByKeyLocally");
    assert_eq!(reduced, [(1, 1), (2, 7), (3, 6)].into_iter().collect());

    let empty = Rdd::<(i32, i32)>::parallelize(Vec::new(), 4).expect("empty pair RDD");
    assert!(
        empty
            .reduce_by_key_locally(|left, right| left + right)
            .expect("empty reduceByKeyLocally")
            .is_empty()
    );
}

#[test]
fn reduce_by_key_locally_is_an_action_and_recomputes_uncached_input() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_value = Arc::clone(&calls);
    let pairs = Rdd::parallelize(vec![(1, 1), (2, 2), (1, 3), (1, 4), (2, 5), (3, 6)], 3)
        .expect("pair RDD")
        .map(move |pair| {
            calls_by_value.fetch_add(1, Ordering::SeqCst);
            pair
        });

    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let first = pairs
        .reduce_by_key_locally(|left, right| left + right)
        .expect("first action");
    assert_eq!(first, [(1, 8), (2, 7), (3, 6)].into_iter().collect());
    assert_eq!(calls.load(Ordering::SeqCst), 6);

    let second = pairs
        .reduce_by_key_locally(|left, right| left + right)
        .expect("second action");
    assert_eq!(second, first);
    assert_eq!(calls.load(Ordering::SeqCst), 12);
}

#[test]
fn reduce_by_key_locally_supports_owned_collection_values() {
    let pairs = Rdd::parallelize(
        vec![(1, vec![1]), (2, vec![2]), (1, vec![3]), (1, vec![4])],
        3,
    )
    .expect("pair RDD");
    let reduced = pairs
        .reduce_by_key_locally(|mut left, right| {
            left.extend(right);
            left
        })
        .expect("collection reducer");
    assert_eq!(reduced.get(&1).cloned(), Some(vec![1, 3, 4]));
    assert_eq!(reduced.get(&2).cloned(), Some(vec![2]));
}
