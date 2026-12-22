use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn flat_map_matches_spark_expansion_order_and_partition_boundaries() {
    let source = Rdd::parallelize(vec![1, 2, 3, 4, 5], 3).expect("source RDD");
    let expanded = source.flat_map(|value| match value {
        1 => vec![10, 11],
        2 => vec![],
        3 => vec![30],
        4 => vec![-4, 4, -4],
        5 => vec![50, 51],
        _ => unreachable!(),
    });
    assert_eq!(expanded.num_partitions(), 3);
    assert_eq!(
        expanded.collect_partitions().expect("expanded partitions"),
        vec![vec![10, 11], vec![30], vec![-4, 4, -4, 50, 51]]
    );
    assert_eq!(
        expanded.collect().expect("expanded collect"),
        vec![10, 11, 30, -4, 4, -4, 50, 51]
    );

    let none = source.flat_map(|_| Vec::<i32>::new());
    assert_eq!(none.num_partitions(), 3);
    assert_eq!(
        none.collect_partitions().expect("zero-output partitions"),
        vec![vec![], vec![], vec![]]
    );

    let empty = Rdd::<i32>::parallelize(Vec::new(), 3).expect("empty RDD");
    assert_eq!(
        empty
            .flat_map(|value| vec![value])
            .collect()
            .expect("empty flatMap"),
        Vec::<i32>::new()
    );

    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_element = Arc::clone(&calls);
    let lazy = source.flat_map(move |value| {
        calls_by_element.fetch_add(1, Ordering::SeqCst);
        vec![value]
    });
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(lazy.count().expect("lazy flatMap count"), 5);
    assert_eq!(calls.load(Ordering::SeqCst), 5);
}
