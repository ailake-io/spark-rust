use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn flat_map_values_matches_spark_expansion_order_and_empty_partitions() {
    let pairs = Rdd::parallelize(vec![(1, "a"), (2, "b"), (1, "c"), (3, "d"), (3, "e")], 3)
        .expect("pair RDD");
    let expanded = pairs.flat_map_values(|value| match value {
        "a" => vec![1, 2],
        "b" => vec![],
        "c" => vec![3],
        "d" => vec![4, 4],
        "e" => vec![5],
        _ => unreachable!(),
    });
    assert_eq!(expanded.num_partitions(), 3);
    assert_eq!(
        expanded.collect_partitions().expect("expanded partitions"),
        vec![
            vec![(1, 1), (1, 2)],
            vec![(1, 3)],
            vec![(3, 4), (3, 4), (3, 5)]
        ]
    );
    assert_eq!(
        expanded.collect().expect("expanded values"),
        vec![(1, 1), (1, 2), (1, 3), (3, 4), (3, 4), (3, 5)]
    );

    let no_output = pairs.flat_map_values(|_| Vec::<i32>::new());
    assert_eq!(no_output.num_partitions(), 3);
    assert_eq!(
        no_output.collect_partitions().expect("empty outputs"),
        vec![vec![], vec![], vec![]]
    );
    let empty = Rdd::<(i32, i32)>::parallelize(Vec::new(), 4).expect("empty pair RDD");
    let mapped_empty = empty.flat_map_values(|value| vec![value]);
    assert_eq!(mapped_empty.num_partitions(), 4);
    assert!(mapped_empty.collect().expect("empty input").is_empty());
}

#[test]
fn flat_map_values_is_lazy_and_keeps_local_pair_placement() {
    let pairs = Rdd::parallelize(vec![(1, "a"), (2, "b"), (1, "c"), (3, "d"), (3, "e")], 3)
        .expect("pair RDD");
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_element = Arc::clone(&calls);
    let lazy = pairs.flat_map_values(move |value| {
        calls_by_element.fetch_add(1, Ordering::SeqCst);
        vec![value, value]
    });
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(lazy.count().expect("flatMapValues action"), 10);
    assert_eq!(calls.load(Ordering::SeqCst), 5);

    let partitioned = pairs.partition_by(4).expect("partition by hash");
    let before = partitioned.collect_partitions().expect("partitioned input");
    let expanded = partitioned.flat_map_values(|value| vec![value, value]);
    let expected = before
        .into_iter()
        .map(|partition| {
            partition
                .into_iter()
                .flat_map(|(key, value)| [(key, value), (key, value)])
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(expanded.num_partitions(), 4);
    assert_eq!(
        expanded.collect_partitions().expect("expanded placement"),
        expected
    );
}
