use engine_rdd::{Rdd, RddError};
use std::collections::HashMap;

fn assignments<T>(rdd: Rdd<(T, &'static str)>) -> HashMap<&'static str, usize>
where
    T: Clone + Send + Sync + 'static,
{
    rdd.map_partitions_with_index(|partition, rows| {
        rows.into_iter()
            .map(|(_, label)| (label, partition))
            .collect()
    })
    .collect()
    .expect("partition assignments should collect")
    .into_iter()
    .collect()
}

#[test]
fn partition_by_spark_hash_supports_f32_pair_keys() {
    let observed = assignments(
        Rdd::parallelize(
            vec![
                (f32::from_bits(0x7f80_0001), "nan_a"),
                (f32::from_bits(0xffc0_0001), "nan_b"),
                (0.0_f32, "positive_zero"),
                (-0.0_f32, "negative_zero"),
                (1.5_f32, "one_and_half"),
            ],
            3,
        )
        .expect("Float key RDD")
        .partition_by_spark_hash(7)
        .expect("Float Spark partitioning"),
    );
    assert_eq!(observed["nan_a"], 0);
    assert_eq!(observed["nan_b"], 0, "all NaN payloads share one partition");
    assert_eq!(observed["positive_zero"], 0);
    assert_eq!(observed["negative_zero"], 5);
    assert_eq!(observed["one_and_half"], 6);
}

#[test]
fn partition_by_spark_hash_supports_f64_pair_keys() {
    let observed = assignments(
        Rdd::parallelize(
            vec![
                (f64::from_bits(0x7ff0_0000_0000_0001), "nan_a"),
                (f64::from_bits(0xfff8_0000_0000_0001), "nan_b"),
                (0.0_f64, "positive_zero"),
                (-0.0_f64, "negative_zero"),
                (1.5_f64, "one_and_half"),
            ],
            3,
        )
        .expect("Double key RDD")
        .partition_by_spark_hash(7)
        .expect("Double Spark partitioning"),
    );
    assert_eq!(observed["nan_a"], 0);
    assert_eq!(observed["nan_b"], 0, "all NaN payloads share one partition");
    assert_eq!(observed["positive_zero"], 0);
    assert_eq!(observed["negative_zero"], 5);
    assert_eq!(observed["one_and_half"], 6);
}

#[test]
fn default_partition_by_matches_pyspark_float_portable_hash() {
    let observed = assignments(
        Rdd::parallelize(
            vec![
                (0.0_f64, "positive_zero"),
                (-0.0_f64, "negative_zero"),
                (1.5_f64, "one_and_half"),
            ],
            3,
        )
        .expect("Double key RDD")
        .partition_by(7)
        .expect("PySpark portable hash partitioning"),
    );
    assert_eq!(observed["positive_zero"], 0);
    assert_eq!(observed["negative_zero"], 0);
    assert_eq!(observed["one_and_half"], 2);
}

#[test]
fn default_partition_by_reports_nan_portable_hash_as_unsupported() {
    let partitioned = Rdd::parallelize(vec![(f64::NAN, "nan")], 1)
        .expect("Double key RDD")
        .partition_by(7)
        .expect("partition count is valid");
    assert_eq!(
        partitioned.collect().unwrap_err(),
        RddError::UnsupportedSparkValueKey
    );
}
