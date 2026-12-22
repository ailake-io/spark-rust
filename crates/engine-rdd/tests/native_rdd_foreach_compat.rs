use engine_rdd::Rdd;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

#[test]
fn foreach_is_lazy_and_repeated_actions_rerun_the_uncached_lineage() {
    let source = Rdd::parallelize(vec![4, 1, 4], 7).expect("source RDD");
    let upstream_calls = Arc::new(AtomicUsize::new(0));
    let calls_for_map = Arc::clone(&upstream_calls);
    let mapped = source.map(move |value| {
        calls_for_map.fetch_add(1, Ordering::SeqCst);
        value
    });
    assert_eq!(mapped.num_partitions(), 7);
    assert_eq!(upstream_calls.load(Ordering::SeqCst), 0);

    let observed = Arc::new(Mutex::new(Vec::new()));
    let observed_by_foreach = Arc::clone(&observed);
    mapped
        .foreach(move |value| {
            observed_by_foreach
                .lock()
                .expect("foreach output lock")
                .push(value);
        })
        .expect("foreach action");

    let mut values = observed.lock().expect("observed values lock").clone();
    values.sort_unstable();
    assert_eq!(values, vec![1, 4, 4]);
    assert_eq!(upstream_calls.load(Ordering::SeqCst), 3);

    let observed_by_second_foreach = Arc::clone(&observed);
    mapped
        .foreach(move |value| {
            observed_by_second_foreach
                .lock()
                .expect("second foreach output lock")
                .push(value);
        })
        .expect("second foreach action");

    let mut values = observed.lock().expect("observed values lock").clone();
    values.sort_unstable();
    assert_eq!(values, vec![1, 1, 4, 4, 4, 4]);
    assert_eq!(upstream_calls.load(Ordering::SeqCst), 6);
}

#[test]
fn foreach_does_not_call_the_function_for_empty_input() {
    let empty = Rdd::<i32>::parallelize(Vec::new(), 5).expect("empty RDD");
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_foreach = Arc::clone(&calls);

    empty
        .foreach(move |_| {
            calls_by_foreach.fetch_add(1, Ordering::SeqCst);
        })
        .expect("empty foreach action");

    assert_eq!(empty.num_partitions(), 5);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[test]
fn foreach_callback_panic_unwinds_instead_of_returning_an_rdd_error() {
    let source = Rdd::parallelize(vec![1], 1).expect("source RDD");
    let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        source.foreach(|value| panic!("foreach marker {value}"))
    }));

    assert!(failure.is_err());
}
