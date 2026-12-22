use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

fn sort_join_rows(rows: &mut [(i32, (Option<&'static str>, Option<i32>))]) {
    rows.sort();
}

#[test]
fn full_outer_join_matches_spark_duplicates_unmatched_keys_and_explicit_partitions() {
    let left = Rdd::parallelize(vec![(1, "a"), (1, "b"), (2, "c"), (4, "d")], 3).expect("left RDD");
    let right =
        Rdd::parallelize(vec![(1, 10), (1, 11), (3, 30), (4, 40), (4, 41)], 4).expect("right RDD");

    let default = left.full_outer_join(&right);
    assert_eq!(default.num_partitions(), 7);
    let explicit = left
        .full_outer_join_with_partitions(&right, 5)
        .expect("explicit fullOuterJoin partitions");
    assert_eq!(explicit.num_partitions(), 5);
    assert_eq!(
        explicit
            .collect_partitions()
            .expect("fullOuterJoin partitions"),
        vec![
            vec![],
            vec![
                (1, (Some("a"), Some(10))),
                (1, (Some("a"), Some(11))),
                (1, (Some("b"), Some(10))),
                (1, (Some("b"), Some(11))),
            ],
            vec![(2, (Some("c"), None))],
            vec![(3, (None, Some(30)))],
            vec![(4, (Some("d"), Some(40))), (4, (Some("d"), Some(41))),],
        ]
    );
    let mut rows = explicit.collect().expect("fullOuterJoin values");
    sort_join_rows(&mut rows);
    assert_eq!(
        rows,
        vec![
            (1, (Some("a"), Some(10))),
            (1, (Some("a"), Some(11))),
            (1, (Some("b"), Some(10))),
            (1, (Some("b"), Some(11))),
            (2, (Some("c"), None)),
            (3, (None, Some(30))),
            (4, (Some("d"), Some(40))),
            (4, (Some("d"), Some(41))),
        ]
    );
    let zero_partitions = left
        .full_outer_join_with_partitions(&right, 0)
        .expect("zero-partition fullOuterJoin");
    assert_eq!(zero_partitions.num_partitions(), 0);
    assert!(
        zero_partitions
            .collect()
            .expect("zero-partition fullOuterJoin action")
            .is_empty()
    );
}

#[test]
fn full_outer_join_computes_each_parent_once_for_all_output_partitions() {
    let left_calls = Arc::new(AtomicUsize::new(0));
    let right_calls = Arc::new(AtomicUsize::new(0));
    let calls_for_left = Arc::clone(&left_calls);
    let calls_for_right = Arc::clone(&right_calls);
    let left = Rdd::parallelize(vec![(1, "a"), (1, "b"), (2, "c"), (4, "d")], 3)
        .expect("left RDD")
        .map(move |row| {
            calls_for_left.fetch_add(1, Ordering::SeqCst);
            row
        });
    let right = Rdd::parallelize(vec![(1, 10), (1, 11), (3, 30), (4, 40), (4, 41)], 4)
        .expect("right RDD")
        .map(move |row| {
            calls_for_right.fetch_add(1, Ordering::SeqCst);
            row
        });

    let joined = left
        .full_outer_join_with_partitions(&right, 5)
        .expect("fullOuterJoin RDD");
    assert_eq!(left_calls.load(Ordering::SeqCst), 0);
    assert_eq!(right_calls.load(Ordering::SeqCst), 0);
    assert_eq!(joined.collect().expect("join action").len(), 8);
    assert_eq!(left_calls.load(Ordering::SeqCst), 4);
    assert_eq!(right_calls.load(Ordering::SeqCst), 5);
    assert_eq!(joined.count().expect("repeated join action"), 8);
    assert_eq!(left_calls.load(Ordering::SeqCst), 4);
    assert_eq!(right_calls.load(Ordering::SeqCst), 5);
}

#[test]
fn full_outer_join_preserves_empty_results_and_local_default_partition_rule() {
    let left = Rdd::<(i32, i32)>::parallelize(Vec::new(), 1).expect("empty left RDD");
    let right = Rdd::<(i32, i32)>::parallelize(Vec::new(), 1).expect("empty right RDD");

    let default = left.full_outer_join(&right);
    assert_eq!(default.num_partitions(), 2);
    assert!(default.collect().expect("empty fullOuterJoin").is_empty());

    let explicit = left
        .full_outer_join_with_partitions(&right, 3)
        .expect("explicit empty fullOuterJoin");
    assert_eq!(explicit.num_partitions(), 3);
    assert!(explicit.collect().expect("explicit empty join").is_empty());
}
