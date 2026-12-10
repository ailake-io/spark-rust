use engine_rdd::{Rdd, RddError};

#[test]
fn cartesian_preserves_spark_partition_pair_and_value_order() {
    let left = Rdd::parallelize(vec!["a", "b"], 2).expect("left RDD");
    let right = Rdd::parallelize(vec![1, 2, 3, 4], 2).expect("right RDD");

    let cartesian = left.cartesian(&right).expect("cartesian RDD");
    assert_eq!(cartesian.num_partitions(), 4);
    assert_eq!(
        cartesian.collect_partitions().expect("partition values"),
        vec![
            vec![("a", 1), ("a", 2)],
            vec![("a", 3), ("a", 4)],
            vec![("b", 1), ("b", 2)],
            vec![("b", 3), ("b", 4)],
        ]
    );
}

#[test]
fn cartesian_keeps_output_partitions_when_an_input_has_no_values() {
    let left = Rdd::parallelize(vec!["a", "b"], 2).expect("left RDD");
    let empty = Rdd::parallelize(Vec::<i32>::new(), 2).expect("empty RDD");

    let cartesian = left.cartesian(&empty).expect("cartesian RDD");
    assert_eq!(cartesian.num_partitions(), 4);
    assert_eq!(
        cartesian.collect_partitions().expect("empty partitions"),
        vec![
            Vec::<(&str, i32)>::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        ]
    );
}

#[test]
fn cartesian_rejects_partition_product_above_spark_int_limit() {
    let partitions = 46_341;
    let left = Rdd::parallelize(Vec::<i32>::new(), partitions).expect("left RDD");
    let right = Rdd::parallelize(Vec::<i32>::new(), partitions).expect("right RDD");

    assert_eq!(
        left.cartesian(&right).err(),
        Some(RddError::PartitionCountOverflow)
    );
}
