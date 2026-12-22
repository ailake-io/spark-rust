use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn glom_preserves_partition_values_and_is_lazy_across_repeated_actions() {
    let source = Rdd::parallelize(vec![5, 1, 5], 5).expect("source RDD");
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_map = Arc::clone(&calls);
    let mapped = source.map(move |value| {
        calls_by_map.fetch_add(1, Ordering::SeqCst);
        value
    });
    let glommed = mapped.glom();

    assert_eq!(glommed.num_partitions(), 5);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        glommed.collect().expect("glom output"),
        vec![vec![], vec![5], vec![], vec![1], vec![5]]
    );
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(
        glommed.collect().expect("repeated glom action"),
        vec![vec![], vec![5], vec![], vec![1], vec![5]]
    );
    assert_eq!(calls.load(Ordering::SeqCst), 6);
}

#[test]
fn glom_returns_one_empty_vector_for_each_empty_source_partition() {
    let empty = Rdd::<i32>::parallelize(Vec::new(), 4).expect("empty RDD");
    let glommed = empty.glom();

    assert_eq!(glommed.num_partitions(), 4);
    assert_eq!(
        glommed.collect().expect("empty glom"),
        vec![vec![], vec![], vec![], vec![]]
    );
}
