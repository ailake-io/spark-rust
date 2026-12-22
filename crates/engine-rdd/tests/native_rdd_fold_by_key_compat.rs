use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn fold_by_key_matches_spark_zero_per_partition_and_explicit_partitions() {
    let pairs = Rdd::parallelize(vec![(1, 1), (2, 2), (1, 3), (1, 4), (2, 5), (3, 6)], 3)
        .expect("pair RDD");
    let folded = pairs.fold_by_key(10, |left, right| left + right);
    assert_eq!(folded.num_partitions(), 3);
    assert_eq!(
        folded.collect_as_map().expect("foldByKey map"),
        [(1, 28), (2, 27), (3, 16)].into_iter().collect()
    );

    let explicit = pairs
        .fold_by_key_with_partitions(5, 10, |left, right| left + right)
        .expect("explicit foldByKey partitions");
    assert_eq!(explicit.num_partitions(), 5);
    assert_eq!(
        explicit.collect_as_map().expect("explicit foldByKey map"),
        [(1, 28), (2, 27), (3, 16)].into_iter().collect()
    );
    assert!(
        pairs
            .fold_by_key_with_partitions(0, 10, |left, right| left + right)
            .is_err()
    );
}

#[test]
fn fold_by_key_clones_mutable_zero_and_handles_empty_input_and_laziness() {
    let list_pairs = Rdd::parallelize(
        vec![
            (1, vec![1]),
            (2, vec![2]),
            (1, vec![3]),
            (1, vec![4]),
            (2, vec![5]),
            (3, vec![6]),
        ],
        3,
    )
    .expect("pair RDD");
    let folded = list_pairs.fold_by_key(vec![0], |mut left, right| {
        left.extend(right);
        left
    });
    assert_eq!(
        folded.collect_as_map().expect("mutable foldByKey map"),
        [
            (1, vec![0, 1, 0, 3, 4]),
            (2, vec![0, 2, 0, 5]),
            (3, vec![0, 6])
        ]
        .into_iter()
        .collect()
    );

    let empty = Rdd::<(i32, i32)>::parallelize(Vec::new(), 4).expect("empty pair RDD");
    let empty_fold = empty.fold_by_key(10, |left, right| left + right);
    assert_eq!(empty_fold.num_partitions(), 4);
    assert!(empty_fold.collect().expect("empty foldByKey").is_empty());

    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_element = Arc::clone(&calls);
    let lazy = Rdd::parallelize(vec![(1, 1), (2, 2), (1, 3), (1, 4), (2, 5), (3, 6)], 3)
        .expect("pair RDD")
        .map(move |pair| {
            calls_by_element.fetch_add(1, Ordering::SeqCst);
            pair
        })
        .fold_by_key(10, |left, right| left + right);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(lazy.collect().expect("foldByKey action").len(), 3);
    assert_eq!(calls.load(Ordering::SeqCst), 6);
}
