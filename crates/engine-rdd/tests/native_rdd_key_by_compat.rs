use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn key_by_preserves_partition_order_values_and_lazy_reexecution() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_value = Arc::clone(&calls);
    let source = Rdd::parallelize(vec![1, 2, 2, 3, 1], 3).expect("source RDD");
    let keyed = source.key_by(move |value| {
        calls_by_value.fetch_add(1, Ordering::SeqCst);
        value % 2
    });

    assert_eq!(keyed.num_partitions(), 3);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        keyed.collect_partitions().expect("keyBy partitions"),
        vec![vec![(1, 1)], vec![(0, 2), (0, 2)], vec![(1, 3), (1, 1)]]
    );
    assert_eq!(calls.load(Ordering::SeqCst), 5);
    assert_eq!(keyed.count().expect("repeated action"), 5);
    assert_eq!(calls.load(Ordering::SeqCst), 10);
}

#[test]
fn key_by_handles_empty_input_and_unhashable_generic_keys() {
    let empty = Rdd::<i32>::parallelize(Vec::new(), 4).expect("empty RDD");
    let keyed_empty = empty.key_by(|value| value % 2);
    assert_eq!(keyed_empty.num_partitions(), 4);
    assert_eq!(
        keyed_empty
            .collect_partitions()
            .expect("empty keyBy partitions"),
        vec![vec![], vec![], vec![], vec![]]
    );

    let values = Rdd::parallelize(vec![1, 2], 2).expect("source RDD");
    let list_keys = values.key_by(|value| vec![*value]);
    assert_eq!(
        list_keys.collect().expect("keyBy accepts Vec keys"),
        vec![(vec![1], 1), (vec![2], 2)]
    );
}
