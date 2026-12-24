use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn zip_with_index_counts_all_partitions_and_uses_prefix_offsets() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_partition = Arc::clone(&calls);
    let source = Rdd::parallelize((0..8).collect::<Vec<_>>(), 4)
        .expect("source RDD")
        .map_partitions_with_index(move |partition, values| {
            calls_by_partition.fetch_add(1, Ordering::SeqCst);
            if partition == 1 || partition == 3 {
                Vec::new()
            } else {
                values.into_iter().map(|value| (partition, value)).collect()
            }
        });

    let indexed = source.zip_with_index().expect("zipWithIndex");
    assert_eq!(indexed.num_partitions(), 4);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        4,
        "PySpark zipWithIndex counts every source partition during construction, including empty and last partitions"
    );

    let expected = vec![((0, 0), 0), ((0, 1), 1), ((2, 4), 2), ((2, 5), 3)];
    assert_eq!(indexed.collect().expect("first collect"), expected);
    assert_eq!(calls.load(Ordering::SeqCst), 8);

    assert_eq!(indexed.collect().expect("second collect"), expected);
    assert_eq!(calls.load(Ordering::SeqCst), 12);
}

#[test]
fn zip_with_index_defers_single_partition_source_until_action() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_partition = Arc::clone(&calls);
    let source = Rdd::parallelize(vec![10, 20, 30], 1)
        .expect("single-partition source")
        .map_partitions_with_index(move |_partition, values| {
            calls_by_partition.fetch_add(1, Ordering::SeqCst);
            values
        });

    let indexed = source.zip_with_index().expect("zipWithIndex");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        indexed.collect().expect("collect indexed values"),
        vec![(10, 0), (20, 1), (30, 2)]
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}
