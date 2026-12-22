use engine_rdd::Rdd;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

#[test]
fn foreach_partition_visits_empty_and_nonempty_partitions_and_repeats_actions() {
    let source = Rdd::parallelize(vec![4, 1, 4], 7).expect("source RDD");
    let upstream_calls = Arc::new(AtomicUsize::new(0));
    let calls_for_map = Arc::clone(&upstream_calls);
    let mapped = source.map(move |value| {
        calls_for_map.fetch_add(1, Ordering::SeqCst);
        value
    });
    let records = Arc::new(Mutex::new(Vec::new()));
    let records_by_foreach = Arc::clone(&records);

    mapped
        .foreach_partition(move |partition, values| {
            records_by_foreach
                .lock()
                .expect("partition records lock")
                .push((partition, values));
        })
        .expect("foreachPartition action");

    let mut observed = records.lock().expect("observed partitions lock").clone();
    observed.sort_by_key(|(partition, _)| *partition);
    assert_eq!(
        observed,
        vec![
            (0, vec![]),
            (1, vec![]),
            (2, vec![4]),
            (3, vec![]),
            (4, vec![1]),
            (5, vec![]),
            (6, vec![4]),
        ]
    );
    assert_eq!(upstream_calls.load(Ordering::SeqCst), 3);

    let repeat_calls = Arc::new(AtomicUsize::new(0));
    let calls_by_second_action = Arc::clone(&repeat_calls);
    mapped
        .foreach_partition(move |_, _| {
            calls_by_second_action.fetch_add(1, Ordering::SeqCst);
        })
        .expect("repeated foreachPartition action");
    assert_eq!(repeat_calls.load(Ordering::SeqCst), 7);
    assert_eq!(upstream_calls.load(Ordering::SeqCst), 6);
}

#[test]
fn foreach_partition_calls_the_function_for_each_empty_partition() {
    let empty = Rdd::<i32>::parallelize(Vec::new(), 5).expect("empty RDD");
    let records = Arc::new(Mutex::new(Vec::new()));
    let records_by_foreach = Arc::clone(&records);

    empty
        .foreach_partition(move |partition, values| {
            records_by_foreach
                .lock()
                .expect("empty partition records lock")
                .push((partition, values));
        })
        .expect("empty foreachPartition action");

    assert_eq!(
        *records.lock().expect("empty records lock"),
        vec![
            (0, vec![]),
            (1, vec![]),
            (2, vec![]),
            (3, vec![]),
            (4, vec![])
        ]
    );
}

#[test]
fn foreach_partition_callback_panic_unwinds_instead_of_returning_an_rdd_error() {
    let source = Rdd::parallelize(vec![1], 1).expect("source RDD");
    let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        source.foreach_partition(|partition, _| panic!("foreachPartition marker {partition}"))
    }));

    assert!(failure.is_err());
}
