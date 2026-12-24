use engine_rdd::Rdd;

fn sorted_partition_bits(rdd: Rdd<Vec<f64>>) -> Vec<Vec<u64>> {
    let mut partitions = rdd.collect().expect("collect float partitions");
    for partition in &mut partitions {
        partition.sort_by(f64::total_cmp);
    }
    partitions
        .into_iter()
        .map(|partition| partition.into_iter().map(f64::to_bits).collect())
        .collect()
}

#[test]
fn float_count_by_value_distinct_and_intersection_match_spark() {
    // Spark 4.3.0 / Python 3.10.12 reference:
    // COUNT_BY_VALUE|[(-0.0, 2), (1.25, 2), (2.5, 1)]
    // DISTINCT|[-0.0, 1.25, 2.5]
    // DISTINCT_PARTITIONS|[[1.25, -0.0, 2.5], [], []]
    // INTERSECTION|[-0.0, 2.5]
    // INTERSECTION_PARTITIONS|[[-0.0], [], [2.5], []]
    let values =
        Rdd::parallelize(vec![1.25_f64, 1.25, -0.0, 0.0, 2.5], 3).expect("float source RDD");

    let mut counts: Vec<_> = values
        .count_by_value()
        .expect("countByValue over f64")
        .into_iter()
        .collect();
    counts.sort_by(|(left, _), (right, _)| left.total_cmp(right));
    assert_eq!(counts.len(), 3);
    assert_eq!(counts[0].0.to_bits(), (-0.0_f64).to_bits());
    assert_eq!(counts[0].1, 2);
    assert_eq!(counts[1], (1.25, 2));
    assert_eq!(counts[2], (2.5, 1));

    let distinct = values
        .distinct_with_partitions(3)
        .expect("distinct with Spark's explicit partition count");
    assert_eq!(
        sorted_partition_bits(distinct.glom()),
        vec![
            vec![(-0.0_f64).to_bits(), 1.25_f64.to_bits(), 2.5_f64.to_bits()],
            vec![],
            vec![],
        ]
    );

    let left = Rdd::parallelize(vec![-0.0_f64, 1.25, 2.5, 2.5], 2).expect("left float RDD");
    let right = Rdd::parallelize(vec![0.0_f64, 2.5, 9.0], 2).expect("right float RDD");
    assert_eq!(
        sorted_partition_bits(left.intersection(&right).glom()),
        vec![
            vec![(-0.0_f64).to_bits()],
            vec![],
            vec![2.5_f64.to_bits()],
            vec![],
        ]
    );

    let tuple_values = Rdd::parallelize(vec![(1.25_f64, -0.0_f64), (1.25, 0.0), (2.5, 1.0)], 2)
        .expect("tuple float source RDD");
    let tuple_counts = tuple_values
        .count_by_value()
        .expect("countByValue over float tuples");
    assert_eq!(tuple_counts.len(), 2);
    assert_eq!(tuple_counts.get(&(1.25, -0.0)), Some(&2));
    assert_eq!(tuple_counts.get(&(2.5, 1.0)), Some(&1));
    assert_eq!(
        tuple_values
            .distinct()
            .collect()
            .expect("distinct float tuples")
            .len(),
        2
    );

    let nan_values = Rdd::parallelize(vec![f64::NAN], 1).expect("NaN RDD");
    assert!(nan_values.count_by_value().is_err());
    assert!(nan_values.distinct().collect().is_err());

    let strings = Rdd::parallelize(vec!["spark", "spark", "rust"], 2).expect("string RDD");
    let string_counts = strings.count_by_value().expect("string counts");
    assert_eq!(string_counts.get(&"spark"), Some(&2));
    assert_eq!(string_counts.into_hash_map().get("spark"), Some(&2));
    assert_eq!(
        strings.distinct().collect().expect("string distinct").len(),
        2
    );

    let chars = Rdd::parallelize(vec!['a', 'a', 'β'], 2).expect("char RDD");
    assert_eq!(
        chars.count_by_value().expect("char counts").get(&'a'),
        Some(&2)
    );

    let f32_values = Rdd::parallelize(vec![-0.0_f32, 0.0, 1.25], 2).expect("f32 RDD");
    assert_eq!(f32_values.count_by_value().expect("f32 counts").len(), 2);
    assert_eq!(
        f32_values.distinct().collect().expect("f32 distinct").len(),
        2
    );
}
