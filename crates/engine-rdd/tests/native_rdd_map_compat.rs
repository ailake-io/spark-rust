use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn map_matches_spark_order_partition_count_generic_output_and_laziness() {
    let source = Rdd::parallelize(vec![1, 2, 3, 4, 5], 3).expect("source RDD");
    let mapped = source.map(|value| value * 10);
    assert_eq!(mapped.num_partitions(), 3);
    assert_eq!(
        mapped.collect_partitions().expect("mapped partitions"),
        vec![vec![10], vec![20, 30], vec![40, 50]]
    );
    assert_eq!(
        mapped.collect().expect("mapped collect"),
        vec![10, 20, 30, 40, 50]
    );

    let strings = source.map(|value| format!("v{value}"));
    assert_eq!(
        strings.collect().expect("generic mapped output"),
        vec!["v1", "v2", "v3", "v4", "v5"]
    );

    let empty = Rdd::<i32>::parallelize(Vec::new(), 4).expect("empty RDD");
    let mapped_empty = empty.map(|value| value + 1);
    assert_eq!(mapped_empty.num_partitions(), 4);
    assert_eq!(
        mapped_empty
            .collect_partitions()
            .expect("mapped empty partitions"),
        vec![vec![], vec![], vec![], vec![]]
    );

    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_element = Arc::clone(&calls);
    let lazy = source.map(move |value| {
        calls_by_element.fetch_add(1, Ordering::SeqCst);
        value * 2
    });
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(lazy.count().expect("lazy map count"), 5);
    assert_eq!(calls.load(Ordering::SeqCst), 5);
}

#[test]
fn map_keeps_local_pair_partition_placement_and_partition_count() {
    let pairs = Rdd::parallelize(vec![(1, "a"), (2, "b"), (3, "c"), (4, "d"), (5, "e")], 3)
        .expect("pair RDD");
    let partitioned = pairs.partition_by(4).expect("partition by hash");
    let before = partitioned.collect_partitions().expect("partitioned input");
    let mapped = partitioned.map(|(key, value)| (key * 10, value));
    let expected = before
        .into_iter()
        .map(|partition| {
            partition
                .into_iter()
                .map(|(key, value)| (key * 10, value))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(mapped.num_partitions(), 4);
    assert_eq!(
        mapped.collect_partitions().expect("mapped pair partitions"),
        expected
    );
}
