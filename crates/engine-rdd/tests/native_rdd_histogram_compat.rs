use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn histogram_matches_spark_for_floats_integers_constants_and_lazy_scans() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_value = Arc::clone(&calls);
    let floats = Rdd::parallelize(vec![-2.0, 0.0, 1.5, 3.0, 8.0], 3)
        .expect("float source")
        .map(move |value| {
            calls_by_value.fetch_add(1, Ordering::SeqCst);
            value
        });

    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        floats.histogram(4).expect("uniform float histogram"),
        (vec![-2.0, 0.5, 3.0, 5.5, 8.0], vec![2, 1, 1, 1])
    );
    assert_eq!(calls.load(Ordering::SeqCst), 10);

    let integers = Rdd::parallelize(vec![0_i32, 1, 2, 3, 4], 2).expect("integer source");
    assert_eq!(
        integers.histogram(4).expect("integer histogram"),
        (vec![0.0, 1.0, 2.0, 3.0, 4.0], vec![1, 1, 1, 2])
    );

    let constant = Rdd::parallelize(vec![5.0, 5.0, 5.0], 2).expect("constant source");
    assert_eq!(
        constant.histogram(4).expect("constant histogram"),
        (vec![5.0, 5.0], vec![3])
    );
}

#[test]
fn histogram_by_buckets_matches_spark_ranges_and_ignores_nan_and_out_of_range_values() {
    let values = Rdd::parallelize(vec![-3.0, -2.0, 0.0, 1.5, 2.0, 3.0, 8.0, 9.0, f64::NAN], 4)
        .expect("explicit histogram source");
    assert_eq!(
        values
            .histogram_by_buckets(&[-2.0, 0.0, 2.0, 8.0], false)
            .expect("explicit buckets"),
        vec![1, 2, 3]
    );

    let all_nan = Rdd::parallelize(vec![f64::NAN], 1).expect("NaN explicit source");
    assert_eq!(
        all_nan
            .histogram_by_buckets(&[0.0, 1.0, 2.0], false)
            .expect("explicit buckets over NaN"),
        vec![0, 0]
    );
}

#[test]
fn histogram_ignores_nan_but_rejects_nan_only_infinity_empty_and_zero_buckets() {
    for values in [vec![f64::NAN, 1.0], vec![1.0, f64::NAN]] {
        let mixed = Rdd::parallelize(values, 1).expect("mixed finite and NaN source");
        assert_eq!(
            mixed.histogram(2).expect("histogram skips NaN"),
            (vec![1.0, 1.0], vec![1])
        );
    }

    for values in [vec![f64::NAN], vec![f64::NAN, f64::NAN]] {
        let nan_only = Rdd::parallelize(values, 1).expect("NaN-only source");
        assert!(nan_only.histogram(2).is_err());
    }

    let infinite = Rdd::parallelize(vec![1.0, f64::INFINITY], 1).expect("infinite source");
    assert!(infinite.histogram(2).is_err());
    let empty = Rdd::<f64>::parallelize(Vec::new(), 3).expect("empty source");
    assert!(empty.histogram(2).is_err());
    let finite = Rdd::parallelize(vec![1.0], 1).expect("finite source");
    assert!(finite.histogram(0).is_err());
}

#[test]
fn histogram_by_buckets_rejects_unsorted_limits() {
    let values = Rdd::parallelize(vec![0.0, 1.0, 2.0], 2).expect("source");
    assert!(
        values
            .histogram_by_buckets(&[0.0, 2.0, 1.0], false)
            .is_err()
    );
    assert!(
        values
            .histogram_by_buckets(&[0.0, 1.0, f64::NAN], false)
            .is_err()
    );
    assert!(
        values
            .histogram_by_buckets(&[f64::NAN, 1.0, 2.0], false)
            .is_err()
    );
}
