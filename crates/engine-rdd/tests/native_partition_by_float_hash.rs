use engine_rdd::HashPartitioner;

#[test]
fn float_hash_partitions_match_java_nan_and_signed_zero_hash_codes() {
    let partitioner = HashPartitioner::new(7).expect("valid partition count");

    assert_eq!(partitioner.get_partition_f32(1.5), 6);
    assert_eq!(partitioner.get_partition_f32(0.0), 0);
    assert_eq!(partitioner.get_partition_f32(-0.0), 5);
    assert_eq!(
        partitioner.get_partition_f32(f32::from_bits(0x7f80_0001)),
        0
    );
    assert_eq!(
        partitioner.get_partition_f32(f32::from_bits(0xffc0_0001)),
        0,
        "all Float NaN payloads use Java's canonical NaN hash"
    );

    assert_eq!(partitioner.get_partition_f64(1.5), 6);
    assert_eq!(partitioner.get_partition_f64(0.0), 0);
    assert_eq!(partitioner.get_partition_f64(-0.0), 5);
    assert_eq!(
        partitioner.get_partition_f64(f64::from_bits(0x7ff0_0000_0000_0001)),
        0
    );
    assert_eq!(
        partitioner.get_partition_f64(f64::from_bits(0xfff8_0000_0000_0001)),
        0,
        "all Double NaN payloads use Java's canonical NaN hash"
    );
}
