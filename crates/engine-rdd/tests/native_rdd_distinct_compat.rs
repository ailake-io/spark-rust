use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn distinct_matches_spark_values_partition_layout_and_explicit_count() {
    let source = Rdd::parallelize(vec![1, 2, 1, 3, 2, 4, 5], 3).expect("source RDD");
    let distinct = source.distinct();
    assert_eq!(distinct.num_partitions(), 3);
    assert_eq!(
        distinct
            .collect_partitions()
            .expect("default distinct partitions"),
        vec![vec![3], vec![1, 4], vec![2, 5]]
    );
    assert_eq!(
        distinct.collect().expect("default distinct values"),
        vec![3, 1, 4, 2, 5]
    );

    let explicit = source
        .distinct_with_partitions(5)
        .expect("distinct with explicit partitions");
    assert_eq!(explicit.num_partitions(), 5);
    assert_eq!(
        explicit
            .collect_partitions()
            .expect("explicit distinct partitions"),
        vec![vec![5], vec![1], vec![2], vec![3], vec![4]]
    );
    assert!(source.distinct_with_partitions(0).is_err());
}

#[test]
fn distinct_handles_empty_inputs_and_reuses_shuffle_materialization() {
    let empty = Rdd::<i32>::parallelize(Vec::new(), 4).expect("empty RDD");
    let distinct_empty = empty.distinct();
    assert_eq!(distinct_empty.num_partitions(), 4);
    assert!(distinct_empty.collect().expect("empty distinct").is_empty());

    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_element = Arc::clone(&calls);
    let values = Rdd::parallelize(vec![1, 2, 1, 3, 2, 4, 5], 3)
        .expect("source RDD")
        .map(move |value| {
            calls_by_element.fetch_add(1, Ordering::SeqCst);
            value
        })
        .distinct();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(values.collect().expect("first distinct action").len(), 5);
    assert_eq!(calls.load(Ordering::SeqCst), 7);
    assert_eq!(values.collect().expect("second distinct action").len(), 5);
    assert_eq!(calls.load(Ordering::SeqCst), 7);
}
