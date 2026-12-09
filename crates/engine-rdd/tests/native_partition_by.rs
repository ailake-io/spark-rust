use engine_rdd::{Rdd, RddError, RddPartitioner};
use std::collections::HashMap;

fn partitioned_keys<K>(pairs: Vec<(K, i32)>, partitions: usize) -> (usize, Vec<(usize, K)>)
where
    K: Clone + Eq + std::hash::Hash + Send + Sync + 'static,
{
    let partitioned = Rdd::parallelize(pairs, 3)
        .expect("source RDD")
        .partition_by(partitions)
        .expect("valid partition count");
    let count = partitioned.num_partitions();
    let tagged = partitioned.map_partitions_with_index(|partition, rows| {
        rows.into_iter().map(|(key, _)| (partition, key)).collect()
    });
    (count, tagged.collect().expect("collect partition IDs"))
}

#[test]
fn partition_by_uses_nonnegative_spark_hash_partitions_for_integers() {
    let (count, assignments) =
        partitioned_keys(vec![(1_i32, 0), (-1, 1), (i32::MIN, 2), (-1, 3)], 7);
    assert_eq!(count, 7);
    let mut observed = HashMap::new();
    for (partition, key) in assignments {
        if let Some(previous) = observed.insert(key, partition) {
            assert_eq!(partition, previous, "equal keys must share a partition");
        }
    }
    // HashPartitioner uses Java/Scala Int.hashCode and nonNegativeMod.
    assert_eq!(observed[&1], 1);
    assert_eq!(observed[&-1], 6);
    assert_eq!(observed[&i32::MIN], 5);
}

#[test]
fn partition_by_uses_java_long_and_string_hash_codes_deterministically() {
    let (_, longs) = partitioned_keys(vec![(1_i64 << 32, 0), (i64::MIN, 1)], 7);
    let observed: HashMap<_, _> = longs.into_iter().map(|(part, key)| (key, part)).collect();
    // Java Long.hashCode(x) is (x ^ (x >>> 32)).toInt.
    assert_eq!(observed[&(1_i64 << 32)], 1);
    assert_eq!(observed[&i64::MIN], 5);

    let (count, first) = partitioned_keys(
        vec![
            ("Aa".to_owned(), 0),
            ("BB".to_owned(), 1),
            ("Aa".to_owned(), 2),
        ],
        13,
    );
    let (_, second) = partitioned_keys(
        vec![
            ("Aa".to_owned(), 0),
            ("BB".to_owned(), 1),
            ("Aa".to_owned(), 2),
        ],
        13,
    );
    assert_eq!(count, 13);
    assert_eq!(
        first, second,
        "partition assignment/order should repeat locally"
    );
    let observed: HashMap<_, _> = first.into_iter().map(|(part, key)| (key, part)).collect();
    // Java String.hashCode maps both "Aa" and "BB" to 2112; 2112 mod 13 = 6.
    assert_eq!(observed["Aa"], 6);
    assert_eq!(observed["BB"], 6);
}

#[test]
fn partition_by_rejects_zero_partitions() {
    let rdd = Rdd::parallelize(vec![("key", 1)], 1).expect("source RDD");
    assert!(rdd.partition_by(0).is_err());
}

#[test]
fn partition_by_maps_optional_null_keys_to_partition_zero() {
    let (_, assignments) = partitioned_keys(vec![(None::<String>, 0), (Some("Aa".into()), 1)], 13);
    let observed: HashMap<_, _> = assignments
        .into_iter()
        .map(|(part, key)| (key, part))
        .collect();
    assert_eq!(observed[&None], 0);
    assert_eq!(observed[&Some("Aa".into())], 6);
}

struct ByLastBit;

impl RddPartitioner<i32> for ByLastBit {
    fn num_partitions(&self) -> usize {
        2
    }

    fn get_partition(&self, key: &i32) -> usize {
        key.unsigned_abs() as usize % 2
    }
}

#[test]
fn partition_by_partitioner_uses_custom_distribution_and_preserves_rows() {
    let partitioned = Rdd::parallelize(vec![(3_i32, "a"), (-2, "b"), (4, "c"), (3, "d")], 3)
        .expect("source RDD")
        .partition_by_partitioner(ByLastBit)
        .expect("valid custom partitioner");
    assert_eq!(partitioned.num_partitions(), 2);

    let observed = partitioned
        .map_partitions_with_index(|partition, rows| {
            rows.into_iter()
                .map(|(key, value)| (partition, key, value))
                .collect()
        })
        .collect()
        .expect("custom partitioning should execute");

    assert_eq!(
        observed,
        vec![(0, -2, "b"), (0, 4, "c"), (1, 3, "a"), (1, 3, "d")]
    );
}

struct OutOfRangePartitioner;

impl RddPartitioner<i32> for OutOfRangePartitioner {
    fn num_partitions(&self) -> usize {
        2
    }

    fn get_partition(&self, _key: &i32) -> usize {
        2
    }
}

#[test]
fn partition_by_partitioner_rejects_out_of_range_partition() {
    let error = Rdd::parallelize(vec![(1_i32, ())], 1)
        .expect("source RDD")
        .partition_by_partitioner(OutOfRangePartitioner)
        .expect("partitioner has a positive partition count")
        .collect()
        .expect_err("out of range assignment should fail");

    assert_eq!(
        error,
        RddError::InvalidPartitionIndex {
            partition: 2,
            partition_count: 2,
        }
    );
}
