use engine_rdd::Rdd;

#[test]
fn mean_matches_spark_for_multiple_partitions_singleton_and_empty_input() {
    let values = Rdd::parallelize(vec![-2.0, 0.0, 3.0, 10.0], 3).expect("source RDD");
    assert_eq!(values.mean().expect("mean values"), 2.75);

    let singleton = Rdd::parallelize(vec![42.0], 4).expect("singleton RDD");
    assert_eq!(singleton.mean().expect("singleton mean"), 42.0);

    let empty = Rdd::<f64>::parallelize(Vec::new(), 4).expect("empty RDD");
    assert_eq!(empty.mean().expect("empty mean"), 0.0);
    assert_eq!(empty.stats().expect("empty statistics").mean, 0.0);
}

#[test]
fn mean_matches_spark_nan_and_infinity_order_in_one_partition() {
    let nan_first = Rdd::parallelize(vec![f64::NAN, 1.0], 1).expect("NaN-first RDD");
    assert!(nan_first.mean().expect("NaN-first mean").is_nan());
    let nan_last = Rdd::parallelize(vec![1.0, f64::NAN], 1).expect("NaN-last RDD");
    assert!(nan_last.mean().expect("NaN-last mean").is_nan());

    let positive_infinity_first =
        Rdd::parallelize(vec![f64::INFINITY, 1.0], 1).expect("infinity-first RDD");
    assert!(
        positive_infinity_first
            .mean()
            .expect("infinity-first mean")
            .is_nan()
    );
    let positive_infinity_last =
        Rdd::parallelize(vec![1.0, f64::INFINITY], 1).expect("infinity-last RDD");
    assert!(
        positive_infinity_last
            .mean()
            .expect("infinity-last mean")
            .is_infinite()
    );

    let mixed_infinities =
        Rdd::parallelize(vec![f64::INFINITY, f64::NEG_INFINITY], 1).expect("mixed infinities RDD");
    assert!(
        mixed_infinities
            .mean()
            .expect("mixed infinities mean")
            .is_nan()
    );
}
