use engine_rdd::Rdd;

fn edge_values() -> Vec<(f64, &'static str)> {
    vec![
        (f64::from_bits(0xfff8_0000_0000_0001), "negative_nan"),
        (f64::INFINITY, "positive_infinity"),
        (0.0, "positive_zero"),
        (-0.0, "negative_zero"),
        (f64::NEG_INFINITY, "negative_infinity"),
        (f64::NAN, "positive_nan"),
    ]
}

#[test]
fn sort_by_matches_spark_float_order_for_nan_zero_and_infinities() {
    let sorted = Rdd::parallelize(edge_values(), 2)
        .expect("source RDD")
        .sort_by(|(key, _)| *key, true)
        .collect()
        .expect("sort_by should accept floating keys");

    assert_eq!(
        sorted.iter().map(|(_, label)| *label).collect::<Vec<_>>(),
        vec![
            "negative_infinity",
            "negative_zero",
            "positive_zero",
            "positive_infinity",
            "negative_nan",
            "positive_nan",
        ]
    );

    let keyed = Rdd::parallelize(edge_values(), 2)
        .expect("keyed source RDD")
        .sort_by_key_with_partitions(5, true)
        .expect("sort_by_key should accept floating-point keys");
    let partitions = keyed.collect_partitions().expect("keyed sort partitions");
    let keyed_labels = partitions
        .iter()
        .flatten()
        .map(|(_, label)| *label)
        .collect::<Vec<_>>();
    assert_eq!(
        keyed_labels,
        vec![
            "negative_infinity",
            "negative_zero",
            "positive_zero",
            "positive_infinity",
            "negative_nan",
            "positive_nan",
        ]
    );
    let nan_partitions = partitions
        .iter()
        .filter(|partition| partition.iter().any(|(_, label)| label.ends_with("nan")))
        .collect::<Vec<_>>();
    assert_eq!(nan_partitions.len(), 1);
    assert_eq!(
        nan_partitions[0]
            .iter()
            .map(|(_, label)| *label)
            .collect::<Vec<_>>(),
        vec!["negative_nan", "positive_nan"],
        "Spark-equivalent NaNs are peers and stay in one partition"
    );
}

#[test]
fn ordered_key_actions_accept_floats_and_keep_nan_highest() {
    let rdd = Rdd::parallelize(edge_values(), 3).expect("source RDD");
    let lowest = rdd
        .take_ordered_by(4, |(key, _)| *key)
        .expect("take_ordered_by should accept floating keys");
    assert_eq!(
        lowest.iter().map(|(_, label)| *label).collect::<Vec<_>>(),
        vec![
            "negative_infinity",
            "negative_zero",
            "positive_zero",
            "positive_infinity",
        ]
    );

    let highest = rdd
        .top_by(2, |(key, _)| *key)
        .expect("top_by should accept floating keys");
    assert_eq!(
        highest.iter().map(|(_, label)| *label).collect::<Vec<_>>(),
        vec!["negative_nan", "positive_nan"]
    );
}

#[test]
fn direct_ordered_actions_accept_float_values() {
    let rdd = Rdd::parallelize(
        vec![f64::NAN, f64::INFINITY, -0.0, 0.0, f64::NEG_INFINITY],
        2,
    )
    .expect("source RDD");
    let lowest = rdd.take_ordered(3).expect("take_ordered should accept f64");
    assert!(lowest[0].is_infinite() && lowest[0].is_sign_negative());
    assert_eq!(lowest[1].to_bits(), (-0.0_f64).to_bits());
    assert_eq!(lowest[2].to_bits(), 0.0_f64.to_bits());
    let highest = rdd.top(1).expect("top should accept f64");
    assert!(highest[0].is_nan());
}
