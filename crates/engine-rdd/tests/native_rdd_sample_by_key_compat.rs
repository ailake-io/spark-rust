use engine_rdd::{HashPartitioner, Rdd, RddError};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

fn seeded_rows() -> Vec<(String, String)> {
    (0..8)
        .map(|index| ("a".to_owned(), format!("a{index}")))
        .chain((0..5).map(|index| ("b".to_owned(), format!("b{index}"))))
        .chain((0..3).map(|index| ("c".to_owned(), format!("c{index}"))))
        .chain((0..2).map(|index| ("d".to_owned(), format!("d{index}"))))
        .collect()
}

fn seeded_fractions() -> HashMap<String, f64> {
    HashMap::from([
        ("a".to_owned(), 0.5),
        ("b".to_owned(), 1.0),
        ("c".to_owned(), 0.4),
        ("d".to_owned(), 0.0),
    ])
}

fn rows(values: &[(&str, &str)]) -> Vec<(String, String)> {
    values
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect()
}

#[test]
fn sample_by_key_matches_spark_seeded_output_without_replacement() {
    let source = Rdd::parallelize(seeded_rows(), 1).expect("source RDD");
    let sampled = source
        .sample_by_key(false, seeded_fractions(), 2024)
        .expect("valid sample");
    let expected = rows(&[
        ("a", "a2"),
        ("a", "a4"),
        ("a", "a5"),
        ("b", "b0"),
        ("b", "b1"),
        ("b", "b2"),
        ("b", "b3"),
        ("b", "b4"),
    ]);

    assert_eq!(sampled.num_partitions(), 1);
    assert_eq!(sampled.collect().expect("sample rows"), expected);
    assert_eq!(sampled.collect().expect("repeat sample rows"), expected);
}

#[test]
fn sample_by_key_matches_spark_seeded_output_with_replacement() {
    let source = Rdd::parallelize(seeded_rows(), 1).expect("source RDD");
    let sampled = source
        .sample_by_key(true, seeded_fractions(), 2024)
        .expect("valid sample");
    let expected = rows(&[
        ("a", "a1"),
        ("a", "a5"),
        ("a", "a5"),
        ("a", "a6"),
        ("a", "a6"),
        ("a", "a7"),
        ("b", "b0"),
        ("b", "b0"),
        ("b", "b0"),
        ("b", "b0"),
        ("b", "b1"),
        ("b", "b4"),
        ("c", "c2"),
    ]);

    assert_eq!(sampled.num_partitions(), 1);
    assert_eq!(sampled.collect().expect("sample rows"), expected);
    assert_eq!(sampled.collect().expect("repeat sample rows"), expected);
}

#[test]
fn sample_by_key_matches_spark_boundary_and_above_one_fractions() {
    let source = Rdd::parallelize(
        rows(&[
            ("zero", "z0"),
            ("one", "o0"),
            ("over", "x0"),
            ("over", "x1"),
        ]),
        1,
    )
    .expect("boundary source");
    let fractions = HashMap::from([
        ("zero".to_owned(), 0.0),
        ("one".to_owned(), 1.0),
        ("over".to_owned(), 1.5),
    ]);

    let without_replacement = source
        .sample_by_key(false, fractions.clone(), 2024)
        .expect("zero, one, and greater-than-one fractions are valid");
    let no_replacement_expected = rows(&[("one", "o0"), ("over", "x0"), ("over", "x1")]);
    assert_eq!(
        without_replacement.collect().expect("sample rows"),
        no_replacement_expected
    );
    assert_eq!(
        without_replacement.collect().expect("repeat sample rows"),
        no_replacement_expected
    );

    let with_replacement = source
        .sample_by_key(true, fractions, 2024)
        .expect("zero, one, and greater-than-one fractions are valid");
    let replacement_expected = rows(&[("one", "o0"), ("over", "x0")]);
    assert_eq!(
        with_replacement.collect().expect("sample rows"),
        replacement_expected
    );
    assert_eq!(
        with_replacement.collect().expect("repeat sample rows"),
        replacement_expected
    );

    // Spark switches to the exponential-sum Poisson sampler at mean >= 20.
    let large_mean = Rdd::parallelize(vec![("large".to_owned(), "only".to_owned())], 1)
        .expect("large-mean source")
        .sample_by_key(true, HashMap::from([("large".to_owned(), 21.0)]), 2024)
        .expect("large-mean sample");
    let large_mean_expected = vec![("large".to_owned(), "only".to_owned()); 15];
    assert_eq!(
        large_mean.collect().expect("large-mean sample rows"),
        large_mean_expected
    );
}

#[test]
fn sample_by_key_reports_missing_fraction_on_action() {
    let source = Rdd::parallelize(
        vec![("present".to_owned(), 1), ("missing".to_owned(), 2)],
        1,
    )
    .expect("source RDD");
    let sampled = source
        .sample_by_key(false, HashMap::from([("present".to_owned(), 1.0)]), 9)
        .expect("sampling transformation is lazy");

    assert_eq!(
        sampled.collect().err(),
        Some(RddError::MissingSamplingFraction)
    );
}

#[test]
fn sample_by_key_keeps_empty_partitions_and_is_repeatable() {
    let source = Rdd::parallelize(rows(&[("a", "a0"), ("b", "b0")]), 5).expect("sparse source RDD");
    let fractions = HashMap::from([("a".to_owned(), 1.0), ("b".to_owned(), 1.0)]);
    let sampled = source
        .sample_by_key(false, fractions, 17)
        .expect("valid sample");
    let expected = rows(&[("a", "a0"), ("b", "b0")]);

    assert_eq!(sampled.num_partitions(), 5);
    assert_eq!(sampled.collect().expect("sample rows"), expected);
    assert_eq!(sampled.collect().expect("repeat sample rows"), expected);

    let empty = Rdd::<(String, String)>::parallelize(Vec::new(), 5)
        .expect("empty source RDD")
        .sample_by_key(true, HashMap::new(), 17)
        .expect("empty sample");
    assert_eq!(empty.num_partitions(), 5);
    assert!(empty.collect().expect("empty result").is_empty());
    assert!(empty.collect().expect("repeat empty result").is_empty());
}

#[test]
fn sample_by_key_preserves_partitioner_metadata_for_lookup() {
    let source = Rdd::parallelize((0..6).map(|key| (key, key)).collect(), 3)
        .expect("source RDD")
        .partition_by_partitioner(HashPartitioner::new(3).expect("partitioner"))
        .expect("partitioned source");

    let visited = Arc::new(AtomicUsize::new(0));
    let visited_by_map = Arc::clone(&visited);
    let counted = source.map_with_preserves_partitioning(
        move |pair| {
            visited_by_map.fetch_add(1, Ordering::SeqCst);
            pair
        },
        true,
    );
    let fractions = (0..6).map(|key| (key, 1.0)).collect::<HashMap<_, _>>();
    let sampled = counted
        .sample_by_key(false, fractions, 2024)
        .expect("sample preserves the source partitioner");

    assert_eq!(sampled.lookup(&2).expect("lookup key 2"), vec![2]);
    assert_eq!(visited.load(Ordering::SeqCst), 2);
}
