use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn map_partitions_matches_spark_partition_calls_order_empty_inputs_and_laziness() {
    let source = Rdd::parallelize(vec![1, 2, 3, 4, 5], 3).expect("source RDD");
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_partition = Arc::clone(&calls);
    let mapped = source.map_partitions(move |values| {
        calls_by_partition.fetch_add(1, Ordering::SeqCst);
        if values.is_empty() {
            Vec::new()
        } else {
            vec![values.into_iter().sum::<i32>()]
        }
    });
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(mapped.num_partitions(), 3);
    assert_eq!(
        mapped.collect_partitions().expect("mapped partitions"),
        vec![vec![1], vec![5], vec![9]]
    );
    assert_eq!(calls.load(Ordering::SeqCst), 3);

    let empty = Rdd::<i32>::parallelize(Vec::new(), 4).expect("empty RDD");
    let empty_calls = Arc::new(AtomicUsize::new(0));
    let calls_by_empty_partition = Arc::clone(&empty_calls);
    let mapped_empty = empty.map_partitions(move |values| {
        calls_by_empty_partition.fetch_add(1, Ordering::SeqCst);
        values
    });
    assert_eq!(mapped_empty.num_partitions(), 4);
    assert_eq!(
        mapped_empty
            .collect_partitions()
            .expect("empty mapped partitions"),
        vec![vec![], vec![], vec![], vec![]]
    );
    assert_eq!(empty_calls.load(Ordering::SeqCst), 4);
}

#[test]
fn map_partitions_keeps_local_pair_partition_placement() {
    let pairs =
        Rdd::parallelize(vec![(1, "a"), (2, "b"), (3, "c"), (4, "d")], 2).expect("pair RDD");
    let partitioned = pairs.partition_by(3).expect("partition by hash");
    let before = partitioned.collect_partitions().expect("partitioned input");
    let mapped = partitioned.map_partitions(|values| values);
    assert_eq!(mapped.num_partitions(), 3);
    assert_eq!(
        mapped.collect_partitions().expect("mapped pair partitions"),
        before
    );
}
