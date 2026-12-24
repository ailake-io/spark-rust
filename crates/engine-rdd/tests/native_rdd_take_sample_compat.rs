use engine_rdd::{Rdd, RddError};

fn values(partitions: usize) -> Rdd<i32> {
    if partitions == 3 {
        // PySpark 4.3 list parallelization batches this input into four
        // source splits before converting a 4 -> 3 coalesce.
        return Rdd::parallelize((0..8).collect(), 4)
            .expect("source RDD")
            .coalesce(3)
            .expect("coalesced source RDD");
    }
    Rdd::parallelize((0..8).collect(), partitions).expect("source RDD")
}

#[test]
fn take_sample_matches_spark_43_seeded_outputs_without_and_with_replacement() {
    let cases = [
        (0_i64, vec![4, 1, 5], vec![1, 2, 4]),
        (42, vec![3, 4, 6], vec![6, 5, 2]),
        (2024, vec![3, 6, 0], vec![5, 0, 4]),
        (-7, vec![6, 7, 2], vec![3, 6, 7]),
    ];

    for (seed, without_replacement, with_replacement) in cases {
        let source = values(3);
        assert_eq!(
            source
                .take_sample(false, 3, seed)
                .expect("without-replacement sample"),
            without_replacement,
            "seed {seed}"
        );
        assert_eq!(
            source
                .take_sample(true, 3, seed)
                .expect("with-replacement sample"),
            with_replacement,
            "seed {seed}"
        );
        assert_eq!(
            source.take_sample(false, 3, seed).expect("repeated sample"),
            without_replacement,
            "repeated no-replacement seed {seed}"
        );
    }
}

#[test]
fn take_sample_matches_spark_full_sample_shuffle_and_replacement_counts() {
    let source = values(3);
    assert_eq!(
        source
            .take_sample(false, 8, 42)
            .expect("full no-replacement sample"),
        [3, 4, 6, 7, 2, 5, 0, 1]
    );
    assert_eq!(
        source
            .take_sample(false, 12, 42)
            .expect("sample larger than source"),
        [3, 4, 6, 7, 2, 5, 0, 1]
    );
    assert_eq!(
        source
            .take_sample(true, 12, 42)
            .expect("replacement sample larger than source"),
        [7, 2, 2, 6, 4, 5, 6, 7, 2, 5, 7, 6]
    );
}

#[test]
fn take_sample_matches_spark_empty_zero_single_and_sparse_partitions() {
    assert_eq!(values(3).take_sample(false, 0, 42).expect("zero count"), []);
    for with_replacement in [false, true] {
        let empty = Rdd::<i32>::parallelize(Vec::new(), 4).expect("empty RDD");
        assert_eq!(
            empty
                .take_sample(with_replacement, 3, 42)
                .expect("empty sample"),
            []
        );
    }

    assert_eq!(
        values(1)
            .take_sample(false, 3, 42)
            .expect("single source partition"),
        [3, 4, 6]
    );
    let sparse = Rdd::parallelize(vec![0, 1], 5).expect("sparse RDD");
    assert_eq!(
        sparse
            .take_sample(false, 2, 42)
            .expect("sparse source partitions"),
        [1, 0]
    );
}

#[test]
fn take_sample_matches_pyspark_int_sized_requests_before_allocating_a_sample() {
    // PySpark 4.3 validates against sys.maxsize, not Int.MaxValue. For
    // without-replacement requests >= the input size it only shuffles the
    // existing rows, so this request is bounded in memory and must succeed.
    let source = Rdd::parallelize(vec![0, 1, 2, 3], 2).expect("small RDD");
    assert_eq!(
        source
            .take_sample(false, 3_000_000_000, 42)
            .expect("large request over small input"),
        [2, 1, 3, 0]
    );

    let empty = Rdd::<i32>::parallelize(Vec::new(), 4).expect("empty RDD");
    assert_eq!(
        empty
            .take_sample(true, 3_000_000_000, 42)
            .expect("large request over empty input"),
        []
    );

    assert!(matches!(
        empty.take_sample(true, usize::MAX, 42),
        Err(RddError::SampleSizeOverflow)
    ));
}
