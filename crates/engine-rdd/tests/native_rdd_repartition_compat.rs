use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn repartition_keeps_the_requested_count_and_all_values() {
    let source = Rdd::parallelize((0..10).collect::<Vec<_>>(), 3).expect("source RDD");
    for requested in [1, 2, 5, 7] {
        let repartitioned = source.repartition(requested).expect("repartition");
        let partitions = repartitioned
            .collect_partitions()
            .expect("repartitioned partitions");
        assert_eq!(partitions.len(), requested);
        let mut values = partitions.into_iter().flatten().collect::<Vec<_>>();
        values.sort_unstable();
        assert_eq!(values, (0..10).collect::<Vec<_>>());
    }
}

#[test]
fn repartition_preserves_empty_and_sparse_inputs_and_rejects_zero() {
    let empty = Rdd::<i32>::parallelize(Vec::new(), 4).expect("empty source");
    let repartitioned = empty.repartition(5).expect("empty repartition");
    assert_eq!(repartitioned.num_partitions(), 5);
    assert_eq!(
        repartitioned.collect_partitions().expect("empty output"),
        vec![vec![]; 5]
    );

    let sparse = Rdd::parallelize(vec![7, 8], 4)
        .expect("sparse source")
        .repartition(5)
        .expect("sparse repartition");
    let mut values = sparse.collect().expect("sparse values");
    values.sort_unstable();
    assert_eq!(values, vec![7, 8]);

    let source = Rdd::parallelize(vec![1], 1).expect("source");
    assert!(source.repartition(0).is_err());
}

#[test]
fn repartition_materializes_the_shuffle_once_across_output_partitions_and_actions() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_value = Arc::clone(&calls);
    let repartitioned = Rdd::parallelize((0..6).collect::<Vec<_>>(), 3)
        .expect("source RDD")
        .map(move |value| {
            calls_by_value.fetch_add(1, Ordering::SeqCst);
            value
        })
        .repartition(5)
        .expect("repartition");

    assert_eq!(calls.load(Ordering::SeqCst), 0);
    for _ in 0..2 {
        let mut values = repartitioned
            .collect_partitions()
            .expect("repartitioned values")
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        values.sort_unstable();
        assert_eq!(values, (0..6).collect::<Vec<_>>());
    }
    assert_eq!(calls.load(Ordering::SeqCst), 6);
}
