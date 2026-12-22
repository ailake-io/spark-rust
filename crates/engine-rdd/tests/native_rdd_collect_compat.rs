use engine_rdd::Rdd;

#[test]
fn collect_preserves_spark_partition_order_and_spark_parallelize_slices() {
    let even = Rdd::parallelize((0..8).collect(), 4).expect("even RDD");
    assert_eq!(
        even.collect_partitions().expect("even partitions"),
        vec![vec![0, 1], vec![2, 3], vec![4, 5], vec![6, 7]]
    );
    assert_eq!(
        even.collect().expect("even collect"),
        (0..8).collect::<Vec<_>>()
    );

    let one = Rdd::parallelize(vec![42], 4).expect("one-value RDD");
    assert_eq!(
        one.collect_partitions().expect("one-value partitions"),
        vec![vec![], vec![], vec![], vec![42]]
    );
    let partition_markers = one.map_partitions_with_index(|partition_id, values| {
        vec![partition_id as i32 * 100 + values.len() as i32]
    });
    assert_eq!(
        partition_markers
            .collect()
            .expect("collect in partition order"),
        vec![0, 100, 200, 301]
    );

    let sparse = Rdd::parallelize(vec![1, 2, 3], 5).expect("sparse RDD");
    assert_eq!(
        sparse.collect_partitions().expect("sparse partitions"),
        vec![vec![], vec![1], vec![], vec![2], vec![3]]
    );
    assert_eq!(sparse.collect().expect("sparse collect"), vec![1, 2, 3]);

    let empty = Rdd::parallelize(Vec::<i32>::new(), 3).expect("empty RDD");
    assert_eq!(
        empty.collect_partitions().expect("empty partitions"),
        vec![vec![], vec![], vec![]]
    );
    assert!(empty.collect().expect("empty collect").is_empty());
}
