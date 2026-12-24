use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn cartesian_recomputes_right_lineage_for_each_left_value() {
    let left_calls = Arc::new(AtomicUsize::new(0));
    let left_calls_by_worker = Arc::clone(&left_calls);
    let left = Rdd::parallelize(vec!["a", "b", "c", "d"], 2)
        .expect("left RDD")
        .map(move |value| {
            left_calls_by_worker.fetch_add(1, Ordering::SeqCst);
            value
        });

    let right_calls = Arc::new(AtomicUsize::new(0));
    let right_calls_by_worker = Arc::clone(&right_calls);
    let right = Rdd::parallelize(vec![1, 2, 3], 3)
        .expect("right RDD")
        .map(move |value| {
            right_calls_by_worker.fetch_add(1, Ordering::SeqCst);
            value
        });
    let product = left.cartesian(&right).expect("Cartesian RDD");

    assert_eq!(left_calls.load(Ordering::SeqCst), 0);
    assert_eq!(right_calls.load(Ordering::SeqCst), 0);
    let values = product.collect().expect("Cartesian output");
    assert_eq!(product.num_partitions(), 6);
    assert_eq!(values.len(), 12);
    assert_eq!(left_calls.load(Ordering::SeqCst), 12);
    // Spark 4.3 constructs a fresh right iterator for each left value.
    assert_eq!(right_calls.load(Ordering::SeqCst), 12);

    assert_eq!(
        product.collect().expect("repeated Cartesian output"),
        values
    );
    assert_eq!(left_calls.load(Ordering::SeqCst), 24);
    assert_eq!(right_calls.load(Ordering::SeqCst), 24);
}

#[test]
fn cartesian_does_not_evaluate_right_partitions_when_left_is_empty() {
    let left_partition_calls = Arc::new(AtomicUsize::new(0));
    let left_calls_by_worker = Arc::clone(&left_partition_calls);
    let left = Rdd::<i32>::parallelize(Vec::new(), 2)
        .expect("empty left RDD")
        .map_partitions(move |values| {
            left_calls_by_worker.fetch_add(1, Ordering::SeqCst);
            values
        });

    let right_partition_calls = Arc::new(AtomicUsize::new(0));
    let right_calls_by_worker = Arc::clone(&right_partition_calls);
    let right = Rdd::parallelize(vec![1, 2, 3], 3)
        .expect("right RDD")
        .map_partitions(move |values| {
            right_calls_by_worker.fetch_add(1, Ordering::SeqCst);
            values
        });

    let product = left.cartesian(&right).expect("Cartesian RDD");
    assert_eq!(product.collect().expect("empty product"), Vec::new());
    assert_eq!(left_partition_calls.load(Ordering::SeqCst), 6);
    assert_eq!(right_partition_calls.load(Ordering::SeqCst), 0);
}
