use engine_rdd::Rdd;
use num_bigint::BigInt;

#[test]
fn sum_matches_spark_for_finite_values_singleton_and_empty_input() {
    let values = Rdd::parallelize(vec![1.5, -2.0, 4.25, 8.0], 3).expect("source RDD");
    assert_eq!(values.sum().expect("sum values"), 11.75);

    let singleton = Rdd::parallelize(vec![42.5], 4).expect("singleton RDD");
    assert_eq!(singleton.sum().expect("singleton sum"), 42.5);

    let empty = Rdd::<f64>::parallelize(Vec::new(), 4).expect("empty RDD");
    assert_eq!(empty.sum().expect("empty sum"), 0.0);
}

#[test]
fn sum_supports_integer_and_unbounded_integer_values() {
    let integers = Rdd::parallelize(vec![1_i32, -2, 4, 8], 3).expect("integer RDD");
    assert_eq!(integers.sum().expect("integer sum"), 11);

    let large_integer = (BigInt::from(1_u8) << 80) + BigInt::from(1_u8);
    let arbitrary_precision = Rdd::parallelize(vec![large_integer], 1).expect("BigInt RDD");
    assert_eq!(
        arbitrary_precision.sum().expect("arbitrary precision sum"),
        (BigInt::from(1_u8) << 80) + BigInt::from(1_u8)
    );
}

#[test]
fn sum_reports_overflow_for_fixed_width_integer_types() {
    let values = Rdd::parallelize(vec![i64::MAX, 1], 1).expect("overflow RDD");
    assert_eq!(
        values.sum().expect_err("fixed-width overflow"),
        engine_rdd::RddError::NumericOverflow
    );
}

#[test]
fn sum_matches_spark_python_310_for_partition_sensitive_float_rounding() {
    let one_partition = Rdd::parallelize(vec![1e16, 1.0, -1e16], 1).expect("one partition");
    // The apache/spark:4.3.0 Docker oracle runs Python 3.10.12, whose built-in
    // sum uses sequential addition within a partition.
    assert_eq!(one_partition.sum().expect("one partition sum"), 0.0);

    let two_partitions = Rdd::parallelize(vec![1e16, 1.0, -1e16], 2).expect("two partitions");
    assert_eq!(two_partitions.sum().expect("two partition sum"), 0.0);

    let three_partitions = Rdd::parallelize(vec![1e16, 1.0, -1e16], 3).expect("three partitions");
    assert_eq!(three_partitions.sum().expect("three partition sum"), 0.0);
}

#[test]
fn sum_matches_spark_for_nan_and_infinity() {
    let nan_first = Rdd::parallelize(vec![f64::NAN, 1.0], 1).expect("NaN-first RDD");
    assert!(nan_first.sum().expect("NaN-first sum").is_nan());

    let nan_last = Rdd::parallelize(vec![1.0, f64::NAN], 1).expect("NaN-last RDD");
    assert!(nan_last.sum().expect("NaN-last sum").is_nan());

    let positive_infinity =
        Rdd::parallelize(vec![f64::INFINITY, 1.0], 1).expect("positive-infinity RDD");
    assert_eq!(
        positive_infinity.sum().expect("positive-infinity sum"),
        f64::INFINITY
    );

    let mixed_infinities =
        Rdd::parallelize(vec![f64::INFINITY, f64::NEG_INFINITY], 1).expect("mixed-infinity RDD");
    assert!(mixed_infinities.sum().expect("mixed-infinity sum").is_nan());

    let finite_overflow =
        Rdd::parallelize(vec![1e308, 1e308, -1e308], 1).expect("finite-overflow RDD");
    assert_eq!(
        finite_overflow.sum().expect("finite-overflow sum"),
        f64::INFINITY
    );
}
