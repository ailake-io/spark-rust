use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

type JoinRow = (i32, (Option<&'static str>, i32));

fn sorted_rows(mut rows: Vec<JoinRow>) -> Vec<JoinRow> {
    rows.sort();
    rows
}

fn sorted_partitions(rows: Vec<Vec<JoinRow>>) -> Vec<Vec<JoinRow>> {
    rows.into_iter().map(sorted_rows).collect()
}

#[test]
fn right_outer_join_matches_spark_for_duplicate_and_unmatched_keys() {
    // Spark 4.3.0 local[2] returns the Cartesian product for duplicate key 1,
    // keeps unmatched right key 3 with a missing left value, and drops left-only
    // key 2. The output partition rows below are from the 5-partition oracle.
    let left = Rdd::parallelize(vec![(1, "a"), (1, "b"), (2, "c"), (4, "d")], 3).expect("left RDD");
    let right =
        Rdd::parallelize(vec![(1, 10), (1, 11), (3, 30), (4, 40), (4, 41)], 4).expect("right RDD");
    let joined = left
        .right_outer_join_with_partitions(&right, 5)
        .expect("five-partition rightOuterJoin");

    assert_eq!(joined.num_partitions(), 5);
    assert_eq!(
        sorted_rows(joined.collect().expect("rightOuterJoin values")),
        vec![
            (1, (Some("a"), 10)),
            (1, (Some("a"), 11)),
            (1, (Some("b"), 10)),
            (1, (Some("b"), 11)),
            (3, (None, 30)),
            (4, (Some("d"), 40)),
            (4, (Some("d"), 41)),
        ]
    );
    assert_eq!(
        sorted_partitions(joined.collect_partitions().expect("output partitions")),
        vec![
            vec![],
            vec![
                (1, (Some("a"), 10)),
                (1, (Some("a"), 11)),
                (1, (Some("b"), 10)),
                (1, (Some("b"), 11)),
            ],
            vec![],
            vec![(3, (None, 30))],
            vec![(4, (Some("d"), 40)), (4, (Some("d"), 41))],
        ]
    );

    let two_partitions = left
        .right_outer_join_with_partitions(&right, 2)
        .expect("two-partition rightOuterJoin");
    assert_eq!(two_partitions.num_partitions(), 2);
    assert_eq!(
        sorted_partitions(
            two_partitions
                .collect_partitions()
                .expect("two output partitions")
        ),
        vec![
            vec![(4, (Some("d"), 40)), (4, (Some("d"), 41))],
            vec![
                (1, (Some("a"), 10)),
                (1, (Some("a"), 11)),
                (1, (Some("b"), 10)),
                (1, (Some("b"), 11)),
                (3, (None, 30)),
            ],
        ]
    );
}

#[test]
fn right_outer_join_matches_spark_for_empty_parents_and_empty_partitions() {
    let empty_left =
        Rdd::<(i32, &'static str)>::parallelize(Vec::new(), 3).expect("empty left RDD");
    let sparse_right =
        Rdd::parallelize(vec![(2, 20), (2, 21), (5, 50)], 4).expect("sparse right RDD");
    let only_right = empty_left
        .right_outer_join_with_partitions(&sparse_right, 4)
        .expect("empty-left rightOuterJoin");
    assert_eq!(only_right.num_partitions(), 4);
    assert_eq!(
        sorted_partitions(
            only_right
                .collect_partitions()
                .expect("empty-left partitions")
        ),
        vec![
            vec![],
            vec![(5, (None, 50))],
            vec![(2, (None, 20)), (2, (None, 21))],
            vec![],
        ]
    );

    let sparse_left =
        Rdd::parallelize(vec![(1, "left-only"), (3, "match")], 4).expect("sparse left RDD");
    let empty_right = Rdd::<(i32, i32)>::parallelize(Vec::new(), 2).expect("empty right RDD");
    let empty_result = sparse_left
        .right_outer_join_with_partitions(&empty_right, 3)
        .expect("empty-right rightOuterJoin");
    assert_eq!(empty_result.num_partitions(), 3);
    assert!(empty_result.collect().expect("empty result").is_empty());
    assert_eq!(
        empty_result
            .collect_partitions()
            .expect("empty result partitions"),
        vec![vec![], vec![], vec![]]
    );

    let both_empty_left =
        Rdd::<(i32, &'static str)>::parallelize(Vec::new(), 2).expect("both-empty left RDD");
    let both_empty_right =
        Rdd::<(i32, i32)>::parallelize(Vec::new(), 4).expect("both-empty right RDD");
    let both_empty = both_empty_left
        .right_outer_join_with_partitions(&both_empty_right, 5)
        .expect("explicit both-empty rightOuterJoin");
    assert_eq!(both_empty.num_partitions(), 5);
    assert!(both_empty.collect().expect("both-empty result").is_empty());
}

#[test]
fn right_outer_join_default_and_zero_partition_counts_match_spark() {
    let left = Rdd::parallelize(vec![(1, "left")], 3).expect("left RDD");
    let right = Rdd::parallelize(vec![(1, 10)], 4).expect("right RDD");
    let default = left.right_outer_join(&right);
    // Spark 4.3.0's PySpark RDD wrapper reports 7 (= 3 + 4) partitions here.
    assert_eq!(default.num_partitions(), 7);

    let empty_left =
        Rdd::<(i32, &'static str)>::parallelize(Vec::new(), 2).expect("empty left RDD");
    let empty_right = Rdd::<(i32, i32)>::parallelize(Vec::new(), 4).expect("empty right RDD");
    assert_eq!(
        empty_left.right_outer_join(&empty_right).num_partitions(),
        6
    );

    // Spark accepts numPartitions=0 and produces an empty, zero-partition RDD.
    let zero = left
        .right_outer_join_with_partitions(&right, 0)
        .expect("Spark accepts zero output partitions");
    assert_eq!(zero.num_partitions(), 0);
    assert!(zero.collect().expect("zero-partition result").is_empty());
}

#[test]
fn right_outer_join_preserves_hash_partitioner_metadata_for_lookup() {
    let left = Rdd::parallelize(vec![(1, "a"), (1, "b"), (2, "c")], 3).expect("left RDD");
    let right = Rdd::parallelize(vec![(1, 10), (1, 11), (3, 30)], 4).expect("right RDD");
    let joined = left
        .right_outer_join_with_partitions(&right, 5)
        .expect("rightOuterJoin");

    let callbacks = Arc::new(AtomicUsize::new(0));
    let callbacks_for_map = Arc::clone(&callbacks);
    let observed = joined.map_partitions_with_index_and_preserves_partitioning(
        move |_, rows| {
            callbacks_for_map.fetch_add(1, Ordering::SeqCst);
            rows
        },
        true,
    );

    assert_eq!(observed.lookup(&1).expect("key 1 rows").len(), 4);
    assert_eq!(callbacks.load(Ordering::SeqCst), 1);
}
