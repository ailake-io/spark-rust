use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn intersection_matches_spark_deduplication_and_default_partition_layout() {
    let left = Rdd::parallelize(vec![1, 2, 2, 3, 4, 4], 3).expect("left RDD");
    let right = Rdd::parallelize(vec![2, 2, 4, 5], 4).expect("right RDD");
    let intersection = left.intersection(&right);

    assert_eq!(intersection.num_partitions(), 7);
    assert_eq!(
        intersection
            .collect_partitions()
            .expect("intersection partition layout"),
        vec![vec![], vec![], vec![2], vec![], vec![4], vec![], vec![]]
    );
    assert_eq!(
        intersection.collect().expect("intersection values"),
        vec![2, 4]
    );
}

#[test]
fn intersection_computes_each_parent_once_and_reuses_the_local_shuffle() {
    let left_calls = Arc::new(AtomicUsize::new(0));
    let right_calls = Arc::new(AtomicUsize::new(0));
    let calls_for_left = Arc::clone(&left_calls);
    let calls_for_right = Arc::clone(&right_calls);
    let left = Rdd::parallelize(vec![1, 2, 2, 3, 4, 4], 3)
        .expect("left RDD")
        .map(move |value| {
            calls_for_left.fetch_add(1, Ordering::SeqCst);
            value
        });
    let right = Rdd::parallelize(vec![2, 2, 4, 5], 4)
        .expect("right RDD")
        .map(move |value| {
            calls_for_right.fetch_add(1, Ordering::SeqCst);
            value
        });
    let intersection = left.intersection(&right);

    assert_eq!(left_calls.load(Ordering::SeqCst), 0);
    assert_eq!(right_calls.load(Ordering::SeqCst), 0);
    assert_eq!(intersection.collect().expect("first action"), vec![2, 4]);
    assert_eq!(left_calls.load(Ordering::SeqCst), 6);
    assert_eq!(right_calls.load(Ordering::SeqCst), 4);
    assert_eq!(intersection.count().expect("repeated action"), 2);
    assert_eq!(left_calls.load(Ordering::SeqCst), 6);
    assert_eq!(right_calls.load(Ordering::SeqCst), 4);
}

#[test]
fn intersection_handles_empty_inputs_and_keeps_sum_of_parent_partitions() {
    let empty_left = Rdd::<i32>::parallelize(Vec::new(), 2).expect("empty left RDD");
    let nonempty_right = Rdd::parallelize(vec![1, 2], 4).expect("right RDD");
    let empty_left_intersection = empty_left.intersection(&nonempty_right);
    assert_eq!(empty_left_intersection.num_partitions(), 6);
    assert!(
        empty_left_intersection
            .collect()
            .expect("empty-left intersection")
            .is_empty()
    );

    let nonempty_left = Rdd::parallelize(vec![1, 2, 2], 3).expect("left RDD");
    let empty_right = Rdd::<i32>::parallelize(Vec::new(), 2).expect("empty right RDD");
    let empty_right_intersection = nonempty_left.intersection(&empty_right);
    assert_eq!(empty_right_intersection.num_partitions(), 5);
    assert!(
        empty_right_intersection
            .collect()
            .expect("empty-right intersection")
            .is_empty()
    );

    let empty_left = Rdd::<i32>::parallelize(Vec::new(), 3).expect("empty left RDD");
    let empty_right = Rdd::<i32>::parallelize(Vec::new(), 4).expect("empty right RDD");
    let both_empty = empty_left.intersection(&empty_right);
    assert_eq!(both_empty.num_partitions(), 7);
    assert!(
        both_empty
            .collect()
            .expect("both-empty intersection")
            .is_empty()
    );
}
