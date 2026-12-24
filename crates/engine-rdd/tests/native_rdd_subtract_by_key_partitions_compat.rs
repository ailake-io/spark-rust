use engine_rdd::{Rdd, RddError};

#[test]
fn subtract_by_key_default_matches_spark_partition_layout_and_duplicates() {
    let left = Rdd::parallelize(
        vec![
            (1, "a1"),
            (1, "a2"),
            (2, "b1"),
            (3, "c1"),
            (3, "c2"),
            (4, "d1"),
            (5, "e1"),
        ],
        3,
    )
    .expect("left RDD");
    let right = Rdd::parallelize(vec![(2, "remove"), (2, "duplicate"), (9, "extra")], 2)
        .expect("right RDD");
    let result = left.subtract_by_key(&right);

    // Spark 4.3 PySpark's default subtractByKey has 3 + 2 output partitions.
    assert_eq!(result.num_partitions(), 5);
    let expected = vec![
        vec![(5, "e1")],
        vec![(1, "a1"), (1, "a2")],
        vec![],
        vec![(3, "c1"), (3, "c2")],
        vec![(4, "d1")],
    ];
    assert_eq!(
        result
            .collect_partitions()
            .expect("subtractByKey partitions"),
        expected
    );
    assert_eq!(
        result.collect_partitions().expect("repeat subtractByKey"),
        expected
    );
    assert_eq!(
        result.lookup(&1).expect("default key lookup"),
        vec!["a1", "a2"]
    );
    assert!(
        result
            .lookup(&2)
            .expect("default missing key lookup")
            .is_empty()
    );

    let explicit_two = left
        .subtract_by_key_with_partitions(&right, 2)
        .expect("subtractByKey with 2 partitions");
    assert_eq!(explicit_two.num_partitions(), 2);
    assert_eq!(
        explicit_two
            .collect_partitions()
            .expect("subtractByKey partitions=2"),
        vec![
            vec![(4, "d1")],
            vec![(1, "a1"), (1, "a2"), (3, "c1"), (3, "c2"), (5, "e1")],
        ]
    );
    assert_eq!(
        explicit_two.lookup(&1).expect("explicit key lookup"),
        vec!["a1", "a2"]
    );
    assert!(
        explicit_two
            .lookup(&2)
            .expect("explicit missing lookup")
            .is_empty()
    );

    let explicit_five = left
        .subtract_by_key_with_partitions(&right, 5)
        .expect("subtractByKey with 5 partitions");
    assert_eq!(explicit_five.num_partitions(), 5);
    assert_eq!(
        explicit_five
            .collect_partitions()
            .expect("subtractByKey partitions=5"),
        expected
    );
    assert_eq!(
        explicit_five.lookup(&3).expect("key 3 lookup"),
        vec!["c1", "c2"]
    );
    assert!(
        explicit_five
            .lookup(&2)
            .expect("missing key lookup")
            .is_empty()
    );

    assert_eq!(
        left.subtract_by_key_with_partitions(&right, 0).err(),
        Some(RddError::InvalidPartitionCount)
    );
}

#[test]
fn subtract_by_key_default_keeps_spark_partition_count_for_empty_inputs() {
    let left =
        Rdd::parallelize(vec![(1, "first"), (1, "second"), (2, "third")], 2).expect("left RDD");
    let empty_right = Rdd::<(i32, ())>::parallelize(Vec::new(), 4).expect("empty right RDD");
    let unchanged = left.subtract_by_key(&empty_right);
    assert_eq!(unchanged.num_partitions(), 6);
    assert_eq!(
        unchanged
            .collect_partitions()
            .expect("empty-right partitions"),
        vec![
            vec![],
            vec![(1, "first"), (1, "second")],
            vec![(2, "third")],
            vec![],
            vec![],
            vec![],
        ]
    );
    assert_eq!(
        unchanged.lookup(&1).expect("default empty-right lookup"),
        vec!["first", "second"]
    );

    let unchanged_two = left
        .subtract_by_key_with_partitions(&empty_right, 2)
        .expect("empty-right subtractByKey partitions=2");
    assert_eq!(
        unchanged_two
            .collect_partitions()
            .expect("empty-right explicit 2"),
        vec![vec![(2, "third")], vec![(1, "first"), (1, "second")]]
    );
    assert_eq!(
        unchanged_two.lookup(&1).expect("empty-right key lookup"),
        vec!["first", "second"]
    );

    let unchanged_five = left
        .subtract_by_key_with_partitions(&empty_right, 5)
        .expect("empty-right subtractByKey partitions=5");
    assert_eq!(
        unchanged_five
            .collect_partitions()
            .expect("empty-right explicit 5"),
        vec![
            vec![],
            vec![(1, "first"), (1, "second")],
            vec![(2, "third")],
            vec![],
            vec![],
        ]
    );

    let empty_left = Rdd::<(i32, &str)>::parallelize(Vec::new(), 2).expect("empty left RDD");
    let right = Rdd::parallelize(vec![(1, "remove"), (2, "remove")], 3).expect("right RDD");
    let empty = empty_left.subtract_by_key(&right);
    assert_eq!(empty.num_partitions(), 5);
    assert_eq!(
        empty.collect_partitions().expect("empty-left partitions"),
        vec![vec![], vec![], vec![], vec![], vec![]]
    );

    let empty_two = empty_left
        .subtract_by_key_with_partitions(&right, 2)
        .expect("empty-left partitions=2");
    assert_eq!(
        empty_two
            .collect_partitions()
            .expect("empty-left explicit 2"),
        vec![vec![], vec![]]
    );

    let empty_five = empty_left
        .subtract_by_key_with_partitions(&right, 5)
        .expect("empty-left partitions=5");
    assert_eq!(
        empty_five
            .collect_partitions()
            .expect("empty-left explicit 5"),
        vec![vec![], vec![], vec![], vec![], vec![]]
    );

    assert_eq!(
        empty_left.subtract_by_key_with_partitions(&right, 0).err(),
        Some(RddError::InvalidPartitionCount)
    );
    assert_eq!(
        empty_left
            .subtract_by_key_with_partitions(&right, i32::MAX as usize + 1)
            .err(),
        Some(RddError::InvalidPartitionCount)
    );
}
