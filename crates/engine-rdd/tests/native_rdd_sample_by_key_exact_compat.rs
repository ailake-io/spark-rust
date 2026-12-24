use engine_rdd::{Rdd, RddError};
use std::collections::HashMap;

fn source_pairs() -> Rdd<(String, String)> {
    let rows = (0..8)
        .map(|index| ("a".to_owned(), format!("a{index}")))
        .chain((0..5).map(|index| ("b".to_owned(), format!("b{index}"))))
        .chain((0..3).map(|index| ("c".to_owned(), format!("c{index}"))))
        .chain((0..2).map(|index| ("d".to_owned(), format!("d{index}"))))
        .collect();
    Rdd::parallelize(rows, 4).expect("source RDD")
}

fn fractions() -> HashMap<String, f64> {
    HashMap::from([
        ("a".to_owned(), 0.5),
        ("b".to_owned(), 1.0),
        ("c".to_owned(), 1.5),
        ("d".to_owned(), 0.0),
    ])
}

#[test]
fn sample_by_key_exact_matches_spark_seeded_output_without_replacement() {
    let sampled = source_pairs()
        .sample_by_key_exact(false, fractions(), 2024)
        .expect("valid exact sample");

    assert_eq!(sampled.num_partitions(), 4);
    let expected = vec![
        ("a".to_owned(), "a0".to_owned()),
        ("a".to_owned(), "a1".to_owned()),
        ("a".to_owned(), "a4".to_owned()),
        ("a".to_owned(), "a7".to_owned()),
        ("b".to_owned(), "b0".to_owned()),
        ("b".to_owned(), "b1".to_owned()),
        ("b".to_owned(), "b2".to_owned()),
        ("b".to_owned(), "b3".to_owned()),
        ("b".to_owned(), "b4".to_owned()),
        ("c".to_owned(), "c0".to_owned()),
        ("c".to_owned(), "c1".to_owned()),
        ("c".to_owned(), "c2".to_owned()),
        // Spark 4.3.0's seeded JVM sampler selected one row for this zero-rate
        // stratum in this mixed fixture, although its isolated zero-rate case
        // returns no rows. Keep the oracle result exact to expose this edge.
        ("d".to_owned(), "d0".to_owned()),
    ];
    assert_eq!(sampled.collect().expect("sample rows"), expected);
    assert_eq!(sampled.collect().expect("repeat sample rows"), expected);
}

#[test]
fn sample_by_key_exact_matches_spark_seeded_output_with_replacement() {
    let sampled = source_pairs()
        .sample_by_key_exact(true, fractions(), 2024)
        .expect("valid exact sample");

    assert_eq!(sampled.num_partitions(), 4);
    let expected = vec![
        ("a".to_owned(), "a0".to_owned()),
        ("a".to_owned(), "a4".to_owned()),
        ("a".to_owned(), "a7".to_owned()),
        ("a".to_owned(), "a7".to_owned()),
        ("b".to_owned(), "b0".to_owned()),
        ("b".to_owned(), "b0".to_owned()),
        ("b".to_owned(), "b2".to_owned()),
        ("b".to_owned(), "b3".to_owned()),
        ("b".to_owned(), "b4".to_owned()),
        ("c".to_owned(), "c0".to_owned()),
        ("c".to_owned(), "c1".to_owned()),
        ("c".to_owned(), "c1".to_owned()),
        ("c".to_owned(), "c1".to_owned()),
        ("c".to_owned(), "c2".to_owned()),
    ];
    assert_eq!(sampled.collect().expect("sample rows"), expected);
    assert_eq!(sampled.collect().expect("repeat sample rows"), expected);
}

#[test]
fn sample_by_key_exact_rejects_invalid_rates_and_zero_rate_can_be_empty() {
    let zero_rate = Rdd::parallelize(vec![("d".to_owned(), "d0".to_owned())], 1)
        .expect("zero-rate source")
        .sample_by_key_exact(false, HashMap::from([("d".to_owned(), 0.0)]), 2024)
        .expect("zero rate is valid");
    assert!(zero_rate.collect().expect("zero-rate sample").is_empty());

    for rate in [-0.1, f64::NAN] {
        assert_eq!(
            source_pairs()
                .sample_by_key_exact(false, HashMap::from([("a".to_owned(), rate)]), 2024)
                .err(),
            Some(RddError::InvalidSamplingFraction)
        );
    }
}

#[test]
fn sample_by_key_exact_reports_missing_fractions_on_action_and_keeps_empty_partitions() {
    let source =
        Rdd::parallelize(vec![("a".to_owned(), 1), ("b".to_owned(), 2)], 2).expect("source RDD");
    let sampled = source
        .sample_by_key_exact(false, HashMap::from([("a".to_owned(), 1.0)]), 9)
        .expect("sample transformation is lazy");
    assert_eq!(
        sampled.collect().err(),
        Some(RddError::MissingSamplingFraction)
    );

    let empty = Rdd::<(String, i32)>::parallelize(Vec::new(), 3)
        .expect("empty pair RDD")
        .sample_by_key_exact(false, HashMap::new(), 9)
        .expect("empty sample");
    assert_eq!(empty.num_partitions(), 3);
    assert_eq!(empty.collect().expect("empty result"), Vec::new());
}
