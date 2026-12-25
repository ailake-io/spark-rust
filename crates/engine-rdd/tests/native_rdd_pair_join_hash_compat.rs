use engine_rdd::{Rdd, RddError};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

fn string_inputs() -> (Rdd<(String, i32)>, Rdd<(String, &'static str)>) {
    let left = Rdd::parallelize(
        vec![
            ("alpha".to_owned(), 1),
            ("beta".to_owned(), 2),
            ("alpha".to_owned(), 3),
            ("delta".to_owned(), 4),
        ],
        3,
    )
    .expect("left pair RDD");
    let right = Rdd::parallelize(
        vec![
            ("alpha".to_owned(), "x"),
            ("gamma".to_owned(), "y"),
            ("beta".to_owned(), "z"),
            ("alpha".to_owned(), "w"),
        ],
        2,
    )
    .expect("right pair RDD");
    (left, right)
}

fn sort_partitions<T: Ord>(mut partitions: Vec<Vec<T>>) -> Vec<Vec<T>> {
    for partition in &mut partitions {
        partition.sort();
    }
    partitions
}

#[test]
fn pair_joins_match_pyspark_string_hash_layout_and_default_counts() {
    let (left, right) = string_inputs();

    let cogrouped = left.cogroup(&right);
    assert_eq!(cogrouped.num_partitions(), 5);
    assert_eq!(
        cogrouped.collect_partitions().expect("cogroup partitions"),
        vec![
            vec![("delta".to_owned(), (vec![4], vec![]))],
            vec![("beta".to_owned(), (vec![2], vec!["z"]))],
            vec![("gamma".to_owned(), (vec![], vec!["y"]))],
            vec![("alpha".to_owned(), (vec![1, 3], vec!["x", "w"]))],
            vec![],
        ]
    );

    let joined = left.join(&right);
    assert_eq!(joined.num_partitions(), 5);
    assert_eq!(
        sort_partitions(joined.collect_partitions().expect("join partitions")),
        vec![
            vec![],
            vec![("beta".to_owned(), (2, "z"))],
            vec![],
            vec![
                ("alpha".to_owned(), (1, "w")),
                ("alpha".to_owned(), (1, "x")),
                ("alpha".to_owned(), (3, "w")),
                ("alpha".to_owned(), (3, "x")),
            ],
            vec![],
        ]
    );

    let left_joined = left.left_outer_join(&right);
    assert_eq!(left_joined.num_partitions(), 5);
    assert_eq!(
        sort_partitions(
            left_joined
                .collect_partitions()
                .expect("left join partitions")
        ),
        vec![
            vec![("delta".to_owned(), (4, None))],
            vec![("beta".to_owned(), (2, Some("z")))],
            vec![],
            vec![
                ("alpha".to_owned(), (1, Some("w"))),
                ("alpha".to_owned(), (1, Some("x"))),
                ("alpha".to_owned(), (3, Some("w"))),
                ("alpha".to_owned(), (3, Some("x"))),
            ],
            vec![],
        ]
    );

    let right_joined = left.right_outer_join(&right);
    assert_eq!(right_joined.num_partitions(), 5);
    assert_eq!(
        sort_partitions(
            right_joined
                .collect_partitions()
                .expect("right join partitions")
        ),
        vec![
            vec![],
            vec![("beta".to_owned(), (Some(2), "z"))],
            vec![("gamma".to_owned(), (None, "y"))],
            vec![
                ("alpha".to_owned(), (Some(1), "w")),
                ("alpha".to_owned(), (Some(1), "x")),
                ("alpha".to_owned(), (Some(3), "w")),
                ("alpha".to_owned(), (Some(3), "x")),
            ],
            vec![],
        ]
    );

    let full_joined = left.full_outer_join(&right);
    assert_eq!(full_joined.num_partitions(), 5);
    assert_eq!(
        sort_partitions(
            full_joined
                .collect_partitions()
                .expect("full join partitions")
        ),
        vec![
            vec![("delta".to_owned(), (Some(4), None))],
            vec![("beta".to_owned(), (Some(2), Some("z")))],
            vec![("gamma".to_owned(), (None, Some("y")))],
            vec![
                ("alpha".to_owned(), (Some(1), Some("w"))),
                ("alpha".to_owned(), (Some(1), Some("x"))),
                ("alpha".to_owned(), (Some(3), Some("w"))),
                ("alpha".to_owned(), (Some(3), Some("x"))),
            ],
            vec![],
        ]
    );
}

#[test]
fn explicit_outer_join_counts_use_portable_hash_and_preserve_lookup_metadata() {
    let (left, right) = string_inputs();
    let left_joined = left
        .left_outer_join_with_partitions(&right, 4)
        .expect("explicit left join count");
    assert_eq!(
        sort_partitions(
            left_joined
                .collect_partitions()
                .expect("left join partitions")
        ),
        vec![
            vec![],
            vec![("delta".to_owned(), (4, None))],
            vec![],
            vec![
                ("alpha".to_owned(), (1, Some("w"))),
                ("alpha".to_owned(), (1, Some("x"))),
                ("alpha".to_owned(), (3, Some("w"))),
                ("alpha".to_owned(), (3, Some("x"))),
                ("beta".to_owned(), (2, Some("z"))),
            ],
        ]
    );

    let joined = left.join(&right);
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_map = Arc::clone(&calls);
    let mapped = joined.map_values(move |value| {
        calls_by_map.fetch_add(1, Ordering::SeqCst);
        value
    });
    assert_eq!(
        mapped.lookup(&"beta".to_owned()).expect("join lookup"),
        [(2, "z")]
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(
        mapped
            .lookup(&"delta".to_owned())
            .expect("missing join key")
            .is_empty()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn group_with_many_uses_portable_hash_and_sums_all_parent_partitions() {
    let (left, right) = string_inputs();
    let third = Rdd::parallelize(
        vec![("alpha".to_owned(), "extra"), ("epsilon".to_owned(), "q")],
        3,
    )
    .expect("third pair RDD");
    let grouped = left.group_with_many(&[right, third]);

    assert_eq!(grouped.num_partitions(), 8);
    assert_eq!(
        grouped.collect_partitions().expect("groupWith partitions"),
        vec![
            vec![],
            vec![("epsilon".to_owned(), (vec![], vec![vec![], vec!["q"]]))],
            vec![],
            vec![
                (
                    "alpha".to_owned(),
                    (vec![1, 3], vec![vec!["x", "w"], vec!["extra"]]),
                ),
                ("beta".to_owned(), (vec![2], vec![vec!["z"], vec![]]),),
                ("gamma".to_owned(), (vec![], vec![vec!["y"], vec![]]),),
            ],
            vec![],
            vec![("delta".to_owned(), (vec![4], vec![vec![], vec![]]))],
            vec![],
            vec![],
        ]
    );
}

#[test]
fn pair_joins_reject_none_keys_with_nonportable_python_hash() {
    let left = Rdd::parallelize(vec![(None::<String>, 1)], 1).expect("left pair RDD");
    let right = Rdd::parallelize(vec![(None::<String>, "x")], 1).expect("right pair RDD");
    assert_eq!(
        left.join(&right).collect().unwrap_err(),
        RddError::UnsupportedSparkValueKey
    );
}

#[test]
fn subtract_by_key_matches_pyspark_portable_hash_layout() {
    // PySpark's subtractByKey is cogroup + filter, so each surviving key sits
    // in its cogroup partition (portable_hash; Python 3.10 string hashing, as
    // the cogroup oracle above).
    let (left, right) = string_inputs();
    for partitions in [None, Some(4)] {
        let (result, cogrouped) = match partitions {
            None => (left.subtract_by_key(&right), left.cogroup(&right)),
            Some(n) => (
                left.subtract_by_key_with_partitions(&right, n)
                    .expect("subtractByKey"),
                left.cogroup_with_partitions(&right, n).expect("cogroup"),
            ),
        };
        let expected: Vec<Vec<(String, i32)>> = cogrouped
            .collect_partitions()
            .expect("cogroup partitions")
            .into_iter()
            .map(|partition| {
                partition
                    .into_iter()
                    .filter(|(_, (_, others))| others.is_empty())
                    .flat_map(|(key, (values, _))| values.into_iter().map(move |v| (key.clone(), v)))
                    .collect()
            })
            .collect();
        assert_eq!(result.collect_partitions().expect("subtractByKey partitions"), expected);
    }
    // Spark 4.3.0 local[2]: hash(-1) == -2 puts -1 in partition 2 of 4.
    let negative = Rdd::parallelize(vec![(-1_i64, "minus"), (1, "plus")], 2).expect("negative RDD");
    let empty = Rdd::<(i64, &str)>::parallelize(vec![], 2).expect("empty RDD");
    assert_eq!(
        negative
            .subtract_by_key_with_partitions(&empty, 4)
            .expect("subtractByKey -1")
            .collect_partitions()
            .expect("negative partitions"),
        vec![vec![], vec![(1, "plus")], vec![(-1, "minus")], vec![]]
    );
}
