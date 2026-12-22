use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn filter_matches_spark_for_subset_all_none_and_empty_inputs() {
    let source = Rdd::parallelize(vec![-4, -3, -2, -1, 0, 1, 2, 3], 4).expect("source RDD");
    let keep_even = source.filter(|value| value % 2 == 0);
    assert_eq!(keep_even.num_partitions(), 4);
    assert_eq!(
        keep_even.collect_partitions().expect("even partitions"),
        vec![vec![-4], vec![-2], vec![0], vec![2]]
    );
    assert_eq!(
        keep_even.collect().expect("even collect"),
        vec![-4, -2, 0, 2]
    );

    let keep_all = source.filter(|_| true);
    assert_eq!(keep_all.num_partitions(), 4);
    assert_eq!(
        keep_all.collect_partitions().expect("all partitions"),
        source.collect_partitions().expect("source partitions")
    );

    let keep_none = source.filter(|_| false);
    assert_eq!(keep_none.num_partitions(), 4);
    assert_eq!(
        keep_none
            .collect_partitions()
            .expect("empty output partitions"),
        vec![vec![], vec![], vec![], vec![]]
    );
    assert_eq!(keep_none.count().expect("empty output count"), 0);

    let empty = Rdd::<i32>::parallelize(Vec::new(), 3).expect("empty RDD");
    let filtered_empty = empty.filter(|_| true);
    assert_eq!(filtered_empty.num_partitions(), 3);
    assert_eq!(
        filtered_empty
            .collect_partitions()
            .expect("empty partitions"),
        vec![vec![], vec![], vec![]]
    );
    assert_eq!(filtered_empty.count().expect("empty count"), 0);

    let predicate_calls = Arc::new(AtomicUsize::new(0));
    let calls = Arc::clone(&predicate_calls);
    let lazy = source.filter(move |_| {
        calls.fetch_add(1, Ordering::SeqCst);
        true
    });
    assert_eq!(predicate_calls.load(Ordering::SeqCst), 0);
    assert_eq!(lazy.count().expect("lazy filter count"), 8);
    assert_eq!(predicate_calls.load(Ordering::SeqCst), 8);
}
