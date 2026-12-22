use engine_rdd::{Rdd, RddError};

#[test]
fn max_and_min_match_spark_for_values_keys_ties_and_empty_input() {
    let values = Rdd::parallelize(vec![3, 1, 5, 5, 2], 3).expect("source RDD");
    assert_eq!(values.max().expect("max value"), 5);
    assert_eq!(values.min().expect("min value"), 1);

    let records = Rdd::parallelize(vec![(2, "a"), (8, "first"), (1, "b"), (8, "second")], 3)
        .expect("record RDD");
    assert_eq!(
        records.max_by(|record| record.0).expect("max by key"),
        (8, "first")
    );
    assert_eq!(
        records.min_by(|record| record.0).expect("min by key"),
        (1, "b")
    );

    let empty = Rdd::<i32>::parallelize(Vec::new(), 3).expect("empty RDD");
    assert_eq!(empty.max(), Err(RddError::EmptyReduce));
    assert_eq!(empty.min(), Err(RddError::EmptyReduce));
    assert_eq!(empty.max_by(|value| *value), Err(RddError::EmptyReduce));
    assert_eq!(empty.min_by(|value| *value), Err(RddError::EmptyReduce));
}

#[test]
fn max_and_min_keep_python_comparison_order_for_nan() {
    let nan_first = Rdd::parallelize(vec![f64::NAN, 1.0], 1).expect("NaN-first RDD");
    assert!(nan_first.max().expect("max NaN-first").is_nan());
    assert!(nan_first.min().expect("min NaN-first").is_nan());

    let nan_last = Rdd::parallelize(vec![1.0, f64::NAN], 1).expect("NaN-last RDD");
    assert_eq!(nan_last.max().expect("max NaN-last"), 1.0);
    assert_eq!(nan_last.min().expect("min NaN-last"), 1.0);
}

#[test]
fn max_by_keeps_python_comparison_order_for_nan_keys() {
    let nan_first =
        Rdd::parallelize(vec![(f64::NAN, "nan"), (1.0, "one")], 1).expect("NaN-first keyed RDD");
    assert!(
        nan_first
            .max_by(|record| record.0)
            .expect("max by NaN key")
            .0
            .is_nan()
    );

    let nan_last =
        Rdd::parallelize(vec![(1.0, "one"), (f64::NAN, "nan")], 1).expect("NaN-last keyed RDD");
    assert_eq!(
        nan_last.max_by(|record| record.0).expect("max by NaN key"),
        (1.0, "one")
    );
}
