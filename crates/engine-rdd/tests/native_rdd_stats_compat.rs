use engine_rdd::Rdd;

fn assert_close(actual: f64, expected: f64, label: &str) {
    let difference = (actual - expected).abs();
    assert!(
        difference <= 1e-12,
        "{label}: expected {expected:?}, got {actual:?} (difference {difference:?})"
    );
}

fn assert_nan(actual: f64, label: &str) {
    assert!(actual.is_nan(), "{label}: expected NaN, got {actual:?}");
}

#[test]
fn stats_and_variance_methods_match_spark_for_fractional_multiple_partitions() {
    let values = Rdd::parallelize(vec![0.5, 1.5, -2.5, 4.5, 8.5], 3)
        .expect("fractional multi-partition RDD");
    let stats = values.stats().expect("stats");

    assert_eq!(stats.count, 5);
    assert_close(stats.sum, 12.5, "sum");
    assert_close(stats.mean, 2.5, "mean");
    assert_close(stats.min, -2.5, "min");
    assert_close(stats.max, 8.5, "max");
    assert_close(stats.variance(), 14.0, "population variance");
    assert_close(values.variance().expect("variance"), 14.0, "RDD variance");
    assert_close(stats.stdev(), 14.0_f64.sqrt(), "population stdev");
    assert_close(values.stdev().expect("stdev"), 14.0_f64.sqrt(), "RDD stdev");
    assert_close(stats.sample_variance(), 17.5, "sample variance");
    assert_close(
        values.sample_variance().expect("sample variance"),
        17.5,
        "RDD sample variance",
    );
    assert_close(stats.sample_stdev(), 17.5_f64.sqrt(), "sample stdev");
    assert_close(
        values.sample_stdev().expect("sample stdev"),
        17.5_f64.sqrt(),
        "RDD sample stdev",
    );
}

#[test]
fn stats_and_variance_methods_match_spark_for_singleton_and_empty_rdds() {
    let singleton = Rdd::parallelize(vec![42.5], 4).expect("singleton RDD");
    let stats = singleton.stats().expect("singleton stats");
    assert_eq!(stats.count, 1);
    assert_close(stats.mean, 42.5, "singleton mean");
    assert_close(stats.sum, 42.5, "singleton sum");
    assert_close(stats.min, 42.5, "singleton min");
    assert_close(stats.max, 42.5, "singleton max");
    assert_close(stats.variance(), 0.0, "singleton variance");
    assert_nan(stats.sample_variance(), "singleton sample variance");
    assert_close(stats.stdev(), 0.0, "singleton stdev");
    assert_nan(stats.sample_stdev(), "singleton sample stdev");
    assert_nan(
        singleton
            .sample_variance()
            .expect("RDD singleton sample variance"),
        "RDD singleton sample variance",
    );
    assert_nan(
        singleton
            .sample_stdev()
            .expect("RDD singleton sample stdev"),
        "RDD singleton sample stdev",
    );

    let empty = Rdd::<f64>::parallelize(Vec::new(), 4).expect("empty RDD");
    let stats = empty.stats().expect("empty stats");
    assert_eq!(stats.count, 0);
    assert_close(stats.mean, 0.0, "empty mean");
    assert_close(stats.sum, 0.0, "empty sum");
    assert_eq!(stats.min, f64::INFINITY);
    assert_eq!(stats.max, f64::NEG_INFINITY);
    assert_nan(stats.variance(), "empty variance");
    assert_nan(stats.sample_variance(), "empty sample variance");
    assert_nan(stats.stdev(), "empty stdev");
    assert_nan(stats.sample_stdev(), "empty sample stdev");
    assert_nan(
        empty.variance().expect("RDD empty variance"),
        "RDD empty variance",
    );
    assert_nan(
        empty.sample_variance().expect("RDD empty sample variance"),
        "RDD empty sample variance",
    );
    assert_nan(empty.stdev().expect("RDD empty stdev"), "RDD empty stdev");
    assert_nan(
        empty.sample_stdev().expect("RDD empty sample stdev"),
        "RDD empty sample stdev",
    );
}

#[test]
fn stats_and_variance_methods_match_spark_nan_propagation() {
    for values in [vec![f64::NAN, 1.0], vec![1.0, f64::NAN]] {
        let stats = Rdd::parallelize(values, 1)
            .expect("NaN RDD")
            .stats()
            .expect("NaN stats");
        assert_eq!(stats.count, 2);
        assert_nan(stats.sum, "NaN sum");
        assert_nan(stats.mean, "NaN mean");
        // Spark's StatCounter min/max ignore NaN values through ordered
        // comparisons, while mean/sum and all variance methods propagate NaN.
        assert_close(stats.min, 1.0, "NaN min");
        assert_close(stats.max, 1.0, "NaN max");
        assert_nan(stats.variance(), "NaN variance");
        assert_nan(stats.stdev(), "NaN stdev");
        assert_nan(stats.sample_variance(), "NaN sample variance");
        assert_nan(stats.sample_stdev(), "NaN sample stdev");
    }

    let partitioned = Rdd::parallelize(vec![f64::NAN, 1.0], 2)
        .expect("partitioned NaN RDD")
        .stats()
        .expect("partitioned NaN stats");
    assert_nan(partitioned.mean, "partitioned NaN mean");
    assert_nan(partitioned.sum, "partitioned NaN sum");
    assert_close(partitioned.min, 1.0, "partitioned NaN min");
    assert_close(partitioned.max, 1.0, "partitioned NaN max");
}

#[test]
fn stats_and_variance_methods_match_spark_infinity_behavior() {
    let positive_first = Rdd::parallelize(vec![f64::INFINITY, 1.0], 1)
        .expect("positive infinity first")
        .stats()
        .expect("positive infinity first stats");
    assert_eq!(positive_first.count, 2);
    assert_nan(positive_first.sum, "positive infinity first sum");
    assert_nan(positive_first.mean, "positive infinity first mean");
    assert_close(positive_first.min, 1.0, "positive infinity first min");
    assert_eq!(positive_first.max, f64::INFINITY);
    assert_nan(
        positive_first.variance(),
        "positive infinity first variance",
    );
    assert_nan(positive_first.stdev(), "positive infinity first stdev");
    assert_nan(
        positive_first.sample_variance(),
        "positive infinity first sample variance",
    );
    assert_nan(
        positive_first.sample_stdev(),
        "positive infinity first sample stdev",
    );

    let positive_last = Rdd::parallelize(vec![1.0, f64::INFINITY], 1)
        .expect("positive infinity last")
        .stats()
        .expect("positive infinity last stats");
    assert_eq!(positive_last.count, 2);
    assert_eq!(positive_last.sum, f64::INFINITY);
    assert_eq!(positive_last.mean, f64::INFINITY);
    assert_close(positive_last.min, 1.0, "positive infinity last min");
    assert_eq!(positive_last.max, f64::INFINITY);
    assert_nan(positive_last.variance(), "positive infinity last variance");
    assert_nan(positive_last.stdev(), "positive infinity last stdev");
    assert_nan(
        positive_last.sample_variance(),
        "positive infinity last sample variance",
    );
    assert_nan(
        positive_last.sample_stdev(),
        "positive infinity last sample stdev",
    );

    let mixed = Rdd::parallelize(vec![f64::INFINITY, f64::NEG_INFINITY], 1)
        .expect("mixed infinities")
        .stats()
        .expect("mixed infinity stats");
    assert_eq!(mixed.count, 2);
    assert_nan(mixed.sum, "mixed infinity sum");
    assert_nan(mixed.mean, "mixed infinity mean");
    assert_eq!(mixed.min, f64::NEG_INFINITY);
    assert_eq!(mixed.max, f64::INFINITY);
    assert_nan(mixed.variance(), "mixed infinity variance");
    assert_nan(mixed.stdev(), "mixed infinity stdev");
    assert_nan(mixed.sample_variance(), "mixed infinity sample variance");
    assert_nan(mixed.sample_stdev(), "mixed infinity sample stdev");

    // Spark merges per-partition StatCounters. With one value in each
    // partition, [+inf, 1] follows mergeStats' weighted-mean branch and stays
    // +inf, even though the same values in one partition produce NaN.
    let partitioned = Rdd::parallelize(vec![f64::INFINITY, 1.0], 2)
        .expect("partitioned positive infinity")
        .stats()
        .expect("partitioned positive infinity stats");
    assert_eq!(partitioned.count, 2);
    assert_eq!(partitioned.mean, f64::INFINITY);
    assert_eq!(partitioned.sum, f64::INFINITY);
    assert_close(partitioned.min, 1.0, "partitioned positive infinity min");
    assert_eq!(partitioned.max, f64::INFINITY);
}
