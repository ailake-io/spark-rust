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

#[test]
fn hll_matches_spark_with_cpython_311() {
    let strings = Rdd::parallelize((0..1000).map(|i| format!("key-{i:04}")).collect(), 4).unwrap();
    let tuples = Rdd::parallelize(
        (0_i32..1000)
            .map(|i| (i % 17, format!("group-{}", i % 11), i))
            .collect(),
        4,
    )
    .unwrap();
    for (rsd, string_estimate, tuple_estimate) in
        [(0.05, 1006, 979), (0.1, 971, 1109), (0.01, 1002, 1001)]
    {
        assert_eq!(
            strings.count_approx_distinct_with_siphash13(rsd).unwrap(),
            string_estimate
        );
        assert_eq!(
            tuples.count_approx_distinct_with_siphash13(rsd).unwrap(),
            tuple_estimate
        );
    }
    let none = Rdd::parallelize(vec![None::<String>, None], 2).unwrap();
    assert_eq!(none.count_approx_distinct_with_siphash13(0.05), Ok(1));
    let nan = Rdd::parallelize(vec![f64::NAN], 1).unwrap();
    assert_eq!(
        nan.count_approx_distinct_with_siphash13(0.05),
        Err(RddError::UnsupportedApproximationType)
    );
}

#[test]
fn group_with_many_keeps_the_selected_worker_hash() {
    let left = Rdd::parallelize(vec![("alpha", 1), ("beta", 2)], 2).unwrap();
    let middle = Rdd::parallelize(vec![("alpha", "x")], 1).unwrap();
    let right = Rdd::parallelize(vec![("é", "y"), ("alpha", "z")], 2).unwrap();
    let result = left
        .group_with_many_with_partitioner(
            &[middle, right],
            PySparkSipHash13Partitioner::new(13).unwrap(),
        )
        .unwrap();
    let buckets = result.collect_partitions().unwrap();
    assert_eq!(
        buckets[8],
        [("alpha", (vec![1], vec![vec!["x"], vec!["z"]]))]
    );
    assert_eq!(buckets[11], [("beta", (vec![2], vec![vec![], vec![]]))]);
    assert_eq!(buckets[1], [("é", (vec![], vec![vec![], vec!["y"]]))]);
    assert_eq!(
        result.lookup(&"alpha").unwrap(),
        [(vec![1], vec![vec!["x"], vec!["z"]])]
    );
}

#[test]
fn repartition_and_sort_keeps_the_selected_worker_hash() {
    let input = Rdd::parallelize(vec![("gamma", 3), ("beta", 2), ("alpha", 1)], 2).unwrap();
    let sorted = input
        .repartition_and_sort_within_partitions_using(
            PySparkSipHash13Partitioner::new(13).unwrap(),
            true,
        )
        .unwrap();
    let buckets = sorted.collect_partitions().unwrap();
    assert_eq!(buckets[8], [("alpha", 1), ("gamma", 3)]);
    assert_eq!(buckets[11], [("beta", 2)]);
    assert_eq!(sorted.lookup(&"gamma").unwrap(), [3]);
}

#[test]
fn value_shuffles_match_spark_with_cpython_311() {
    let left = Rdd::parallelize(
        vec![
            Some("alpha"),
            Some("beta"),
            Some("alpha"),
            Some("é"),
            None,
            Some("gamma"),
            Some("gamma"),
        ],
        5,
    )
    .unwrap();
    let right = Rdd::parallelize(vec![Some("beta"), None, Some("é"), Some("東京")], 8).unwrap();

    let expected = |entries: &[(usize, Vec<Option<&'static str>>)]| {
        let mut buckets = vec![Vec::new(); 13];
        for (index, items) in entries {
            buckets[*index] = items.clone();
        }
        buckets
    };
    assert_eq!(
        left.distinct_with_siphash13(13)
            .unwrap()
            .collect_partitions()
            .unwrap(),
        expected(&[
            (0, vec![None]),
            (1, vec![Some("é")]),
            (8, vec![Some("alpha"), Some("gamma")]),
            (11, vec![Some("beta")])
        ]),
    );
    assert_eq!(
        left.intersection_with_siphash13(&right)
            .collect_partitions()
            .unwrap(),
        expected(&[
            (0, vec![None]),
            (1, vec![Some("é")]),
            (11, vec![Some("beta")])
        ]),
    );
    let survivors = vec![Some("alpha"), Some("alpha"), Some("gamma"), Some("gamma")];
    assert_eq!(
        left.subtract_with_siphash13(&right, 13)
            .unwrap()
            .collect_partitions()
            .unwrap(),
        expected(&[(8, survivors.clone())]),
    );
    let right_without_null = Rdd::parallelize(vec![Some("beta"), Some("é")], 8).unwrap();
    assert_eq!(
        left.subtract_with_siphash13(&right_without_null, 13)
            .unwrap()
            .collect_partitions()
            .unwrap(),
        expected(&[(0, vec![None]), (8, survivors)]),
    );
}

#[test]
fn subtract_by_key_reuses_the_shuffle_across_actions() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let calls = Arc::new(AtomicUsize::new(0));
    let observe = {
        let calls = calls.clone();
        move |pair| {
            calls.fetch_add(1, Ordering::Relaxed);
            pair
        }
    };
    let left = Rdd::parallelize(vec![("alpha", 1), ("alpha", 2), ("beta", 3)], 3)
        .unwrap()
        .map(observe.clone());
    let right = Rdd::parallelize(vec![("beta", 4)], 2).unwrap().map(observe);
    let result = left.subtract_by_key_with_partitions(&right, 13).unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    for _ in 0..2 {
        assert_eq!(result.collect().unwrap(), [("alpha", 1), ("alpha", 2)]);
        assert_eq!(calls.load(Ordering::Relaxed), 4);
    }
}
