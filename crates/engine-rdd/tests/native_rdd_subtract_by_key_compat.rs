use engine_rdd::Rdd;

#[test]
fn subtract_by_key_removes_all_matching_left_rows_and_preserves_values() {
    let left = Rdd::parallelize(vec![("a", 1), ("b", 4), ("b", 5), ("a", 2), ("c", 7)], 3)
        .expect("left RDD");
    let right = Rdd::parallelize(vec![("a", "present"), ("a", "duplicate")], 1).expect("right RDD");

    let result = left.subtract_by_key(&right);

    assert_eq!(
        result.num_partitions(),
        left.num_partitions() + right.num_partitions()
    );
    let mut rows = result.collect().expect("subtractByKey result");
    rows.sort_unstable();
    assert_eq!(rows, vec![("b", 4), ("b", 5), ("c", 7)]);
}

#[test]
fn subtract_by_key_preserves_every_left_row_when_other_is_empty() {
    let left =
        Rdd::parallelize(vec![(1, "first"), (1, "second"), (2, "third")], 2).expect("left RDD");
    let right = Rdd::parallelize(Vec::<(i32, ())>::new(), 4).expect("empty right RDD");

    let result = left.subtract_by_key(&right);

    assert_eq!(
        result.num_partitions(),
        left.num_partitions() + right.num_partitions()
    );
    let mut rows = result.collect().expect("subtractByKey result");
    rows.sort_unstable();
    assert_eq!(rows, vec![(1, "first"), (1, "second"), (2, "third")]);
}

#[test]
fn subtract_by_key_returns_empty_for_empty_left() {
    let left = Rdd::parallelize(Vec::<(i32, i32)>::new(), 2).expect("empty left RDD");
    let right = Rdd::parallelize(vec![(1, "present")], 1).expect("right RDD");

    let result = left.subtract_by_key(&right);

    assert_eq!(
        result.num_partitions(),
        left.num_partitions() + right.num_partitions()
    );
    assert!(result.collect().expect("subtractByKey result").is_empty());
}
