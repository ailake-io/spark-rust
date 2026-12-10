use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use engine_rdd::{Rdd, RddError};

#[test]
fn random_split_uses_spark_partition_seeds_and_half_open_ranges() {
    let source = Rdd::parallelize((0..18).collect::<Vec<_>>(), 3).expect("source RDD");
    let splits = source
        .random_split(&[1.0, 2.0, 1.0], 0)
        .expect("valid weights");

    assert_eq!(splits[0].collect().expect("first split"), vec![2, 8, 9]);
    assert_eq!(
        splits[1].collect().expect("middle split"),
        vec![1, 3, 4, 5, 6, 7, 11, 12, 13, 14, 15, 17]
    );
    assert_eq!(splits[2].collect().expect("last split"), vec![0, 10, 16]);

    let mut all = splits
        .iter()
        .flat_map(|split| split.collect().expect("split values"))
        .collect::<Vec<_>>();
    all.sort_unstable();
    assert_eq!(all, (0..18).collect::<Vec<_>>());
}

#[test]
fn random_split_handles_zero_and_single_weights() {
    let source = Rdd::parallelize((0..8).collect::<Vec<_>>(), 2).expect("source RDD");
    let splits = source
        .random_split(&[0.0, 1.0, 0.0], 7)
        .expect("zero weights are valid");

    assert_eq!(splits[0].collect().expect("zero split"), Vec::<i32>::new());
    assert_eq!(
        splits[1].collect().expect("full split"),
        (0..8).collect::<Vec<_>>()
    );
    assert_eq!(splits[2].collect().expect("zero split"), Vec::<i32>::new());

    let only_split = source
        .random_split(&[4.0], 7)
        .expect("one positive weight is valid");
    assert_eq!(only_split.len(), 1);
    assert_eq!(
        only_split[0].collect().expect("single split"),
        (0..8).collect::<Vec<_>>()
    );
}

#[test]
fn random_split_stays_lazy_and_repeats_with_the_same_seed() {
    let evaluations = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&evaluations);
    let source = Rdd::parallelize((0..12).collect::<Vec<_>>(), 3)
        .expect("source RDD")
        .map(move |value| {
            counter.fetch_add(1, Ordering::SeqCst);
            value
        });
    let splits = source
        .random_split(&[1.0, 1.0], 1234)
        .expect("valid weights");

    assert_eq!(evaluations.load(Ordering::SeqCst), 0);
    let first = splits[0].collect().expect("first evaluation");
    assert_eq!(evaluations.load(Ordering::SeqCst), 12);
    let second = splits[0].collect().expect("second evaluation");
    assert_eq!(evaluations.load(Ordering::SeqCst), 24);
    assert_eq!(first, second);
}

#[test]
fn random_split_matches_spark_when_finite_weight_sum_overflows() {
    let source = Rdd::parallelize(vec![1, 2, 3], 2).expect("source RDD");
    let splits = source
        .random_split(&[f64::MAX, f64::MAX], 0)
        .expect("Spark accepts finite weights whose sum overflows to infinity");

    assert_eq!(splits.len(), 2);
    assert!(splits[0].collect().expect("first split").is_empty());
    assert!(splits[1].collect().expect("second split").is_empty());
}

#[test]
fn random_split_rejects_empty_negative_or_zero_total_weights() {
    let source = Rdd::parallelize(vec![1, 2, 3], 1).expect("source RDD");
    for weights in [&[][..], &[0.0, 0.0][..], &[-1.0, 2.0][..]] {
        assert_eq!(
            source.random_split(weights, 1).err(),
            Some(RddError::InvalidSplitWeights)
        );
    }
}
