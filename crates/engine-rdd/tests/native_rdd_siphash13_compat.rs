use engine_rdd::{PySparkSipHash13Partitioner, Rdd, RddError, RddPartitioner};

#[test]
fn siphash13_layout_matches_cpython_worker() {
    // CPython 3.12 with PYTHONHASHSEED=0, 13 output partitions.
    let vectors = [
        ("", 0, 8),
        ("alpha", 8, 4),
        ("beta", 11, 10),
        ("delta", 9, 0),
        ("gamma", 8, 2),
        ("é", 1, 3),
        ("東京", 5, 3),
        ("𝄞", 2, 1),
        ("abcdefghijk", 12, 9),
    ];
    let partitioner = PySparkSipHash13Partitioner::new(13).unwrap();
    let rdd = Rdd::parallelize(vectors.iter().map(|&(key, _, _)| (key, 1)).collect(), 3).unwrap();
    let partitioned = rdd.partition_by_partitioner(partitioner).unwrap();
    let buckets = partitioned.collect_partitions().unwrap();
    for (key, string_bucket, tuple_bucket) in vectors {
        assert!(buckets[string_bucket].contains(&(key, 1)), "{key:?}");
        assert_eq!(partitioned.lookup(&key).unwrap(), [1]);
        assert_eq!(
            partitioner
                .try_get_partition(&(key.to_owned(), 7_i32))
                .unwrap(),
            tuple_bucket,
            "{key:?}"
        );
    }
}

#[test]
fn siphash13_partitioner_handles_none_and_rejects_nan() {
    let partitioner = PySparkSipHash13Partitioner::new(13).unwrap();
    assert_eq!(partitioner.try_get_partition(&None::<String>), Ok(0));
    assert_eq!(
        partitioner.try_get_partition(&f64::NAN),
        Err(RddError::UnsupportedSparkValueKey)
    );
    assert!(PySparkSipHash13Partitioner::new(0).is_err());
    assert!(PySparkSipHash13Partitioner::new(i32::MAX as usize + 1).is_err());
}

#[test]
fn subtract_by_key_keeps_the_selected_worker_hash() {
    let left = Rdd::parallelize(vec![("alpha", 1), ("beta", 2), ("é", 3)], 3).unwrap();
    let right = Rdd::parallelize(vec![("beta", ())], 2).unwrap();
    let result = left
        .subtract_by_key_with_partitioner(&right, PySparkSipHash13Partitioner::new(13).unwrap())
        .unwrap();
    let buckets = result.collect_partitions().unwrap();
    assert_eq!(buckets[8], [("alpha", 1)]);
    assert_eq!(buckets[1], [("é", 3)]);
    assert_eq!(buckets.iter().map(Vec::len).sum::<usize>(), 2);
    assert_eq!(result.lookup(&"alpha").unwrap(), [1]);
    assert!(result.lookup(&"beta").unwrap().is_empty());
}
