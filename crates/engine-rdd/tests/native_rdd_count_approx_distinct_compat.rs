use engine_rdd::{Rdd, RddError};

#[derive(Clone)]
struct UnmappedValue;

// Spark oracle: apache/spark:4.3.0, PySpark 3.10.12, local[2]. The matching
// inputs and full output are recorded by RddCountApproxDistinctReference.py:
// integers -> 1006 / 1194 / 1001 at relativeSD .05 / .1 / .01;
// strings -> 993 / 870 / 1003; tuples -> 963 / 977 / 1004.
#[test]
fn count_approx_distinct_matches_spark_for_numeric_string_and_tuple_inputs() {
    let integers = Rdd::parallelize((0_i32..1000).collect(), 4).expect("integer RDD");
    assert_eq!(
        integers
            .count_approx_distinct()
            .expect("default relativeSD"),
        1006
    );
    assert_eq!(
        integers
            .count_approx_distinct_with_relative_sd(0.1)
            .expect("relativeSD 0.1"),
        1194
    );
    assert_eq!(
        integers
            .count_approx_distinct_with_relative_sd(0.01)
            .expect("relativeSD 0.01"),
        1001
    );

    let strings = Rdd::parallelize(
        (0..1000).map(|index| format!("key-{index:04}")).collect(),
        4,
    )
    .expect("string RDD");
    assert_eq!(
        strings
            .count_approx_distinct_with_relative_sd(0.05)
            .expect("string relativeSD 0.05"),
        993
    );
    assert_eq!(
        strings
            .count_approx_distinct_with_relative_sd(0.1)
            .expect("string relativeSD 0.1"),
        870
    );
    assert_eq!(
        strings
            .count_approx_distinct_with_relative_sd(0.01)
            .expect("string relativeSD 0.01"),
        1003
    );

    let tuples = Rdd::parallelize(
        (0_i32..1000)
            .map(|index| (index % 17, format!("group-{}", index % 11), index))
            .collect(),
        4,
    )
    .expect("tuple RDD");
    assert_eq!(
        tuples
            .count_approx_distinct_with_relative_sd(0.05)
            .expect("tuple relativeSD 0.05"),
        963
    );
    assert_eq!(
        tuples
            .count_approx_distinct_with_relative_sd(0.1)
            .expect("tuple relativeSD 0.1"),
        977
    );
    assert_eq!(
        tuples
            .count_approx_distinct_with_relative_sd(0.01)
            .expect("tuple relativeSD 0.01"),
        1004
    );
}

#[test]
fn count_approx_distinct_matches_spark_for_duplicates_and_empty_input() {
    // Spark 4.3.0 returns 4 for both tested relative errors and 0 for an empty
    // four-partition RDD.
    let duplicates =
        Rdd::parallelize(vec![1_i32, 2, 1, 3, 2, 1, 4, 4, 4, 4], 4).expect("duplicate RDD");
    assert_eq!(
        duplicates
            .count_approx_distinct_with_relative_sd(0.05)
            .expect("duplicate relativeSD 0.05"),
        4
    );
    assert_eq!(
        duplicates
            .count_approx_distinct_with_relative_sd(0.1)
            .expect("duplicate relativeSD 0.1"),
        4
    );

    let empty = Rdd::<i32>::parallelize(Vec::new(), 4).expect("empty RDD");
    assert_eq!(empty.count_approx_distinct().expect("empty default"), 0);
    assert_eq!(
        empty
            .count_approx_distinct_with_relative_sd(0.1)
            .expect("empty relativeSD 0.1"),
        0
    );
}

#[test]
fn count_approx_distinct_rejects_unmapped_rust_types_and_invalid_relative_sd() {
    let unsupported = Rdd::parallelize(vec![UnmappedValue], 1).expect("unsupported-type RDD");
    assert_eq!(
        unsupported.count_approx_distinct(),
        Err(RddError::UnsupportedApproximationType)
    );

    let integers = Rdd::parallelize(vec![1_i32, 2, 3], 2).expect("integer RDD");
    assert_eq!(
        integers.count_approx_distinct_with_relative_sd(0.0000169),
        Err(RddError::InvalidApproximationError)
    );
    assert_eq!(
        integers.count_approx_distinct_with_relative_sd(f64::NAN),
        Err(RddError::InvalidApproximationError)
    );
}
