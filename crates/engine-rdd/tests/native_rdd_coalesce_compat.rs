use engine_rdd::Rdd;

#[test]
fn coalesce_without_shuffle_uses_spark_contiguous_floor_ranges_with_empty_partitions() {
    // Spark parallelize creates source partitions [], [1], [], [2], [3]. Its
    // no-locality coalescer maps 5 -> 3 with floor(i * n / m) boundaries.
    let rdd = Rdd::parallelize(vec![1, 2, 3], 5).expect("source RDD");

    assert_eq!(
        rdd.coalesce(3)
            .expect("coalesce")
            .collect_partitions()
            .expect("partitions"),
        vec![vec![], vec![1], vec![2, 3]]
    );
}

#[test]
fn coalesce_noop_and_shuffle_count_follow_requested_partition_semantics() {
    let rdd = Rdd::parallelize(vec![10, 20], 3).expect("source RDD");

    let no_op = rdd.coalesce(9).expect("coalesce to more partitions");
    assert_eq!(no_op.num_partitions(), 3);
    assert_eq!(no_op.collect().expect("no-op values"), vec![10, 20]);
    assert!(rdd.coalesce(0).is_err());

    let shuffled = rdd
        .coalesce_with_shuffle(5, true)
        .expect("shuffle coalesce");
    assert_eq!(shuffled.num_partitions(), 5);
    let mut values = shuffled.collect().expect("shuffle values");
    values.sort_unstable();
    assert_eq!(values, vec![10, 20]);
}
