use engine_rdd::{Rdd, RddError};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

fn counted_source(calls: Arc<AtomicUsize>) -> Rdd<i32> {
    let calls_by_partition = Arc::clone(&calls);
    Rdd::parallelize(vec![1, 2, 3, 4, 5], 7)
        .expect("seven-partition source")
        .map_partitions_with_index(move |_partition, values| {
            calls_by_partition.fetch_add(1, Ordering::SeqCst);
            values
        })
}

#[test]
fn tree_aggregate_matches_spark_for_depth_empty_partitions_and_repeated_actions() {
    for depth in [1, 2, 4] {
        let calls = Arc::new(AtomicUsize::new(0));
        let source = counted_source(Arc::clone(&calls));

        assert_eq!(
            source
                .tree_aggregate(
                    0_i64,
                    |sum, value| sum + i64::from(value),
                    |a, b| a + b,
                    depth
                )
                .expect("first treeAggregate"),
            15,
            "depth {depth}"
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            7,
            "depth {depth}, first action"
        );

        assert_eq!(
            source
                .tree_aggregate(
                    0_i64,
                    |sum, value| sum + i64::from(value),
                    |a, b| a + b,
                    depth
                )
                .expect("repeated treeAggregate"),
            15,
            "depth {depth} repeated"
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            14,
            "depth {depth}, repeated action"
        );
    }
}

#[test]
fn tree_reduce_matches_spark_for_depth_empty_partitions_and_repeated_actions() {
    for depth in [1, 2, 4] {
        let calls = Arc::new(AtomicUsize::new(0));
        let source = counted_source(Arc::clone(&calls));

        assert_eq!(
            source
                .tree_reduce(|left, right| left + right, depth)
                .expect("first treeReduce"),
            15,
            "depth {depth}"
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            7,
            "depth {depth}, first action"
        );

        assert_eq!(
            source
                .tree_reduce(|left, right| left + right, depth)
                .expect("repeated treeReduce"),
            15,
            "depth {depth} repeated"
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            14,
            "depth {depth}, repeated action"
        );
    }
}

#[test]
fn tree_aggregate_and_tree_reduce_match_spark_empty_and_invalid_depth_semantics() {
    let empty = Rdd::<i32>::parallelize(Vec::new(), 4).expect("four-partition empty RDD");
    assert_eq!(
        empty
            .tree_aggregate(37_i64, |sum, value| sum + i64::from(value), |a, b| a + b, 2)
            .expect("treeAggregate over empty partitions"),
        148,
        "treeAggregate applies the zero once for each of four partitions"
    );
    assert_eq!(
        empty.tree_reduce(|left, right| left + right, 2),
        Err(RddError::EmptyReduce)
    );

    let nonempty = Rdd::parallelize(vec![1, 2, 3], 4).expect("source RDD");
    assert_eq!(
        nonempty.tree_aggregate(0_i64, |a, v| a + i64::from(v), |a, b| a + b, 0),
        Err(RddError::InvalidTreeDepth)
    );
    assert_eq!(
        nonempty.tree_reduce(|left, right| left + right, 0),
        Err(RddError::InvalidTreeDepth)
    );
}

#[test]
fn tree_aggregate_preserves_partition_order_for_depth_one() {
    let values =
        Rdd::parallelize(vec!["a", "b", "c", "d", "e"], 7).expect("seven-partition string RDD");
    assert_eq!(
        values
            .tree_aggregate(
                String::new(),
                |mut output, value| {
                    output.push_str(value);
                    output
                },
                |mut left, right| {
                    left.push_str(&right);
                    left
                },
                1,
            )
            .expect("depth-one ordered aggregation"),
        "abcde"
    );
}
