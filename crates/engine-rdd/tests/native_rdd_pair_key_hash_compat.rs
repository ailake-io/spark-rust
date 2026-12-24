use engine_rdd::{Rdd, RddPartitioner};

struct CustomStringPartitioner;

impl RddPartitioner<&'static str> for CustomStringPartitioner {
    fn num_partitions(&self) -> usize {
        4
    }

    fn get_partition(&self, key: &&'static str) -> usize {
        (key.len() + key.chars().next().map_or(0, |ch| u32::from(ch) as usize)) % 4
    }
}

fn sorted_partitions(
    mut partitions: Vec<Vec<(&'static str, i32)>>,
) -> Vec<Vec<(&'static str, i32)>> {
    for partition in &mut partitions {
        partition.sort_unstable_by_key(|(key, _)| *key);
    }
    partitions
}

#[test]
fn pair_key_operations_match_pyspark_portable_hash_layout_for_strings() {
    // Spark 4.3.0 / PySpark 3.10.12 oracle with PYTHONHASHSEED=0, local[2],
    // four explicit output partitions:
    // [[], [('delta', 6)], [], [('alpha', 4), ('beta', 7), ('gamma', 4)]]
    let source = Rdd::parallelize(
        vec![
            ("alpha", 1),
            ("beta", 2),
            ("alpha", 3),
            ("gamma", 4),
            ("beta", 5),
            ("delta", 6),
        ],
        4,
    )
    .expect("four-partition source RDD");
    let expected = vec![
        vec![],
        vec![("delta", 6)],
        vec![],
        vec![("alpha", 4), ("beta", 7), ("gamma", 4)],
    ];

    let reduced = source
        .reduce_by_key_with_partitions(4, |left, right| left + right)
        .expect("reduceByKey with four output partitions");
    assert_eq!(
        sorted_partitions(reduced.collect_partitions().expect("reduce partitions")),
        expected
    );

    let combined = source
        .combine_by_key_with_partitions(
            4,
            |value| value,
            |sum, value| sum + value,
            |left, right| left + right,
        )
        .expect("combineByKey with four output partitions");
    assert_eq!(
        sorted_partitions(combined.collect_partitions().expect("combine partitions")),
        expected
    );

    let aggregated = source
        .aggregate_by_key_with_partitions(4, 0, |sum, value| sum + value, |a, b| a + b)
        .expect("aggregateByKey with four output partitions");
    assert_eq!(
        sorted_partitions(
            aggregated
                .collect_partitions()
                .expect("aggregate partitions")
        ),
        expected
    );

    let custom_partitioned = source
        .partition_by_partitioner(CustomStringPartitioner)
        .expect("custom input partitioner");
    assert_eq!(
        sorted_partitions(
            custom_partitioned
                .collect_partitions()
                .expect("custom input layout")
        ),
        vec![
            vec![("gamma", 4)],
            vec![("delta", 6)],
            vec![("alpha", 1), ("alpha", 3), ("beta", 2), ("beta", 5)],
            vec![],
        ]
    );
    let default_reduced = custom_partitioned.reduce_by_key(|left, right| left + right);
    assert_eq!(
        sorted_partitions(
            default_reduced
                .collect_partitions()
                .expect("default reduceByKey partitions")
        ),
        expected
    );
    assert_eq!(
        default_reduced.lookup(&"beta").expect("partitioned lookup"),
        vec![7]
    );
}
