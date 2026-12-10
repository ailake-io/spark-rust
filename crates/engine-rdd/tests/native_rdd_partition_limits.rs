use engine_rdd::{HashPartitioner, Rdd, RddError};

#[test]
fn source_and_hash_partitioner_reject_counts_outside_spark_int_range() {
    let too_many_partitions = i32::MAX as usize + 1;

    assert_eq!(
        Rdd::<i32>::parallelize(Vec::new(), too_many_partitions).err(),
        Some(RddError::InvalidPartitionCount)
    );
    assert_eq!(
        HashPartitioner::new(too_many_partitions).err(),
        Some(RddError::InvalidPartitionCount)
    );
}
