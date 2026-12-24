use engine_rdd::{Rdd, RddError};

#[test]
fn zip_matches_spark_partition_order_and_keeps_empty_partitions() {
    let left = Rdd::parallelize(vec!["l0", "l1", "l2", "l3", "l4", "l5"], 3).expect("left RDD");
    let right = Rdd::parallelize(vec![10, 11, 12, 13, 14, 15], 3).expect("right RDD");
    let zipped = left.zip(&right).expect("matching partition counts");
    let expected = vec![
        vec![("l0", 10), ("l1", 11)],
        vec![("l2", 12), ("l3", 13)],
        vec![("l4", 14), ("l5", 15)],
    ];

    assert_eq!(zipped.num_partitions(), 3);
    assert_eq!(
        zipped.collect_partitions().expect("zip partitions"),
        expected
    );
    assert_eq!(zipped.collect_partitions().expect("repeat zip"), expected);

    let sparse_left = Rdd::parallelize(vec!["e0", "e1"], 4).expect("sparse left RDD");
    let sparse_right = Rdd::parallelize(vec![40, 41], 4).expect("sparse right RDD");
    let sparse = sparse_left.zip(&sparse_right).expect("sparse zip");
    assert_eq!(
        sparse.collect_partitions().expect("sparse zip partitions"),
        vec![vec![], vec![("e0", 40)], vec![], vec![("e1", 41)]]
    );
}

#[test]
fn zip_rejects_partition_count_and_per_partition_length_mismatches() {
    let left = Rdd::parallelize(vec!["p0", "p1"], 2).expect("left RDD");
    let right = Rdd::parallelize(vec![30, 31, 32], 3).expect("right RDD");
    assert_eq!(
        left.zip(&right).err(),
        Some(RddError::PartitionCountMismatch { left: 2, right: 3 })
    );

    let unequal_left =
        Rdd::parallelize(vec!["u0", "u1", "u2", "u3", "u4"], 3).expect("unequal left RDD");
    let unequal_right =
        Rdd::parallelize(vec![20, 21, 22, 23, 24, 25], 3).expect("unequal right RDD");
    let unequal = unequal_left
        .zip(&unequal_right)
        .expect("matching partition counts");
    assert_eq!(
        unequal.collect().err(),
        Some(RddError::PartitionLengthMismatch {
            partition: 0,
            left: 1,
            right: 2,
        })
    );
}

#[test]
fn union_concatenates_partition_layouts_and_preserves_duplicates() {
    let left = Rdd::parallelize(vec!["a", "dup", "dup", "c"], 3).expect("left RDD");
    let right = Rdd::parallelize(vec!["dup", "d", "d"], 2).expect("right RDD");
    let union = left.union(&right);
    let expected = vec![
        vec!["a"],
        vec!["dup"],
        vec!["dup", "c"],
        vec!["dup"],
        vec!["d", "d"],
    ];

    assert_eq!(union.num_partitions(), 5);
    assert_eq!(
        union.collect_partitions().expect("union partitions"),
        expected
    );
    assert_eq!(union.collect_partitions().expect("repeat union"), expected);
}

#[test]
fn union_with_empty_left_keeps_both_sides_partition_slots() {
    let empty = Rdd::<&str>::parallelize(Vec::new(), 2).expect("empty RDD");
    let right = Rdd::parallelize(vec!["r0", "r1", "r2"], 2).expect("right RDD");
    let union = empty.union(&right);

    assert_eq!(union.num_partitions(), 4);
    assert_eq!(
        union.collect_partitions().expect("union partitions"),
        vec![vec![], vec![], vec!["r0"], vec!["r1", "r2"]]
    );
}

#[test]
fn subtract_removes_matching_values_and_preserves_unmatched_duplicates() {
    let left = Rdd::parallelize(vec![1, 1, 2, 2, 3, 3, 4], 3).expect("left RDD");
    let right = Rdd::parallelize(vec![2, 9, 9], 2).expect("right RDD");
    let result = left.subtract(&right);
    let mut first = result.collect().expect("subtract result");
    first.sort_unstable();
    let mut second = result.collect().expect("repeat subtract result");
    second.sort_unstable();

    assert_eq!(first, vec![1, 1, 3, 3, 4]);
    assert_eq!(second, first);
}

#[test]
fn subtract_matches_spark_default_partition_count_and_layout() {
    let left = Rdd::parallelize(vec![1, 1, 2, 2, 3, 3, 4], 3).expect("left RDD");
    let right = Rdd::parallelize(vec![2, 9, 9], 2).expect("right RDD");
    let result = left.subtract(&right);

    // Spark 4.3 PySpark returned 5 partitions for the default subtract here,
    // equal to the sum of the 3- and 2-partition inputs.
    assert_eq!(result.num_partitions(), 5);
    let expected = vec![vec![], vec![1, 1], vec![], vec![3, 3], vec![4]];
    assert_eq!(
        result.collect_partitions().expect("subtract partitions"),
        expected
    );
    assert_eq!(
        result.collect_partitions().expect("repeat subtract"),
        expected
    );

    let explicit_two = left
        .subtract_with_partitions(&right, 2)
        .expect("two subtract partitions");
    assert_eq!(
        explicit_two
            .collect_partitions()
            .expect("subtract partitions=2"),
        vec![vec![4], vec![1, 1, 3, 3]]
    );

    let explicit_five = left
        .subtract_with_partitions(&right, 5)
        .expect("five subtract partitions");
    assert_eq!(
        explicit_five
            .collect_partitions()
            .expect("subtract partitions=5"),
        expected
    );

    assert_eq!(
        left.subtract_with_partitions(&right, 0).err(),
        Some(RddError::InvalidPartitionCount)
    );
}

#[test]
fn subtract_with_empty_input_matches_spark_default_partition_layout() {
    let empty_left = Rdd::<i32>::parallelize(Vec::new(), 2).expect("empty left RDD");
    let right = Rdd::parallelize(vec![1, 1, 2], 3).expect("right RDD");
    let empty_result = empty_left.subtract(&right);
    assert_eq!(empty_result.num_partitions(), 5);
    assert_eq!(
        empty_result
            .collect_partitions()
            .expect("empty result partitions"),
        vec![vec![], vec![], vec![], vec![], vec![]]
    );

    let left = Rdd::parallelize(vec![1, 1, 2], 2).expect("left RDD");
    let empty_right = Rdd::<i32>::parallelize(Vec::new(), 4).expect("empty right RDD");
    let unchanged = left.subtract(&empty_right);
    assert_eq!(unchanged.num_partitions(), 6);
    assert_eq!(
        unchanged
            .collect_partitions()
            .expect("unchanged partitions"),
        vec![vec![], vec![1, 1], vec![2], vec![], vec![], vec![]]
    );

    let unchanged_two = left
        .subtract_with_partitions(&empty_right, 2)
        .expect("two empty-right subtract partitions");
    assert_eq!(
        unchanged_two
            .collect_partitions()
            .expect("empty-right partitions=2"),
        vec![vec![2], vec![1, 1]]
    );

    let unchanged_five = left
        .subtract_with_partitions(&empty_right, 5)
        .expect("five empty-right subtract partitions");
    assert_eq!(
        unchanged_five
            .collect_partitions()
            .expect("empty-right partitions=5"),
        vec![vec![], vec![1, 1], vec![2], vec![], vec![]]
    );

    let empty_two = empty_left
        .subtract_with_partitions(&right, 2)
        .expect("two empty-left subtract partitions");
    assert_eq!(
        empty_two
            .collect_partitions()
            .expect("empty-left partitions=2"),
        vec![vec![], vec![]]
    );

    let empty_five = empty_left
        .subtract_with_partitions(&right, 5)
        .expect("five empty-left subtract partitions");
    assert_eq!(
        empty_five
            .collect_partitions()
            .expect("empty-left partitions=5"),
        vec![vec![], vec![], vec![], vec![], vec![]]
    );
}

#[test]
fn subtract_with_partitions_rejects_invalid_partition_counts() {
    let left = Rdd::parallelize(vec![1], 1).expect("left RDD");
    let right = Rdd::parallelize(Vec::new(), 1).expect("right RDD");

    assert_eq!(
        left.subtract_with_partitions(&right, 0).err(),
        Some(RddError::InvalidPartitionCount)
    );
    assert_eq!(
        left.subtract_with_partitions(&right, i32::MAX as usize + 1)
            .err(),
        Some(RddError::InvalidPartitionCount)
    );
}
