use engine_rdd::{HashPartitioner, Rdd, RddError, RddPartitioner, RddSparkValueKey};
use std::collections::HashMap;

fn partitioned_keys<K>(pairs: Vec<(K, i32)>, partitions: usize) -> (usize, Vec<(usize, K)>)
where
    K: Clone + Eq + std::hash::Hash + RddSparkValueKey + Send + Sync + 'static,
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

fn partitioned_keys_with_partitioner<K, P>(
    pairs: Vec<(K, i32)>,
    partitioner: P,
) -> (usize, Vec<(usize, K)>)
where
    K: Clone + Eq + std::hash::Hash + Send + Sync + 'static,
    P: RddPartitioner<K>,
{
    let partitioned = Rdd::parallelize(pairs, 3)
        .expect("source RDD")
        .partition_by_partitioner(partitioner)
        .expect("valid partitioner");
    let count = partitioned.num_partitions();
    let tagged = partitioned.map_partitions_with_index(|partition, rows| {
        rows.into_iter().map(|(key, _)| (partition, key)).collect()
    });
    (count, tagged.collect().expect("collect partition IDs"))
}

#[test]
fn partition_by_uses_pyspark_portable_hash_for_integers_and_strings() {
    let (count, assignments) =
        partitioned_keys(vec![(1_i32, 0), (-1, 1), (i32::MIN, 2), (-1, 3)], 7);
    assert_eq!(count, 7);
    let mut observed = HashMap::new();
    for (partition, key) in assignments {
        if let Some(previous) = observed.insert(key, partition) {
            assert_eq!(partition, previous, "equal keys must share a partition");
        }
    }
    // Python hash(-1) is -2, then portable_hash is reduced with Python's
    // nonnegative modulo for the requested partition count.
    assert_eq!(observed[&1], 1);
    assert_eq!(observed[&-1], 5);
    assert_eq!(observed[&i32::MIN], 5);

    let (_, strings) = partitioned_keys(
        vec![
            ("alpha".to_owned(), 1),
            ("beta".to_owned(), 2),
            ("alpha".to_owned(), 3),
            ("gamma".to_owned(), 4),
            ("beta".to_owned(), 5),
            ("delta".to_owned(), 6),
        ],
        4,
    );
    let observed: HashMap<_, _> = strings
        .into_iter()
        .map(|(partition, key)| (key, partition))
        .collect();
    assert_eq!(observed["delta"], 1);
    assert_eq!(observed["alpha"], 3);
    assert_eq!(observed["beta"], 3);
    assert_eq!(observed["gamma"], 3);
}

#[test]
fn partition_by_uses_pyspark_portable_hash_for_options_and_tuples() {
    let (_, options) = partitioned_keys(vec![(Some("Aa".to_owned()), 1)], 13);
    let observed: HashMap<_, _> = options
        .into_iter()
        .map(|(partition, key)| (key, partition))
        .collect();
    assert_eq!(observed[&Some("Aa".into())], 9);

    let (_, tuples) = partitioned_keys(
        vec![
            (("Aa".to_owned(), 1_i32), 0),
            (("BB".to_owned(), 2_i32), 1),
            (("CC".to_owned(), 3_i32), 2),
            (("Aa".to_owned(), 1_i32), 3),
        ],
        13,
    );
    let observed: HashMap<_, _> = tuples
        .into_iter()
        .map(|(partition, key)| (key, partition))
        .collect();
    assert_eq!(observed[&("Aa".to_owned(), 1)], 8);
    assert_eq!(observed[&("BB".to_owned(), 2)], 11);
    assert_eq!(observed[&("CC".to_owned(), 3)], 11);
}

#[test]
fn partition_by_reports_none_portable_hash_as_unsupported() {
    let partitioned = Rdd::parallelize(vec![(None::<String>, 1)], 1)
        .expect("optional key RDD")
        .partition_by(13)
        .expect("partition count is valid");
    assert_eq!(
        partitioned.collect().unwrap_err(),
        RddError::UnsupportedSparkValueKey
    );
}

#[test]
fn explicit_hash_partitioner_uses_java_long_and_string_hash_codes() {
    let (_, longs) = partitioned_keys_with_partitioner(
        vec![(1_i64 << 32, 0), (i64::MIN, 1)],
        HashPartitioner::new(7).expect("valid JVM hash partitioner"),
    );
    let observed: HashMap<_, _> = longs.into_iter().map(|(part, key)| (key, part)).collect();
    // Java Long.hashCode(x) is (x ^ (x >>> 32)).toInt.
    assert_eq!(observed[&(1_i64 << 32)], 1);
    assert_eq!(observed[&i64::MIN], 5);

    let (count, first) = partitioned_keys_with_partitioner(
        vec![
            ("Aa".to_owned(), 0),
            ("BB".to_owned(), 1),
            ("Aa".to_owned(), 2),
        ],
        HashPartitioner::new(13).expect("valid JVM hash partitioner"),
    );
    let (_, second) = partitioned_keys_with_partitioner(
        vec![
            ("Aa".to_owned(), 0),
            ("BB".to_owned(), 1),
            ("Aa".to_owned(), 2),
        ],
        HashPartitioner::new(13).expect("valid JVM hash partitioner"),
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
