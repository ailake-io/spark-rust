use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn to_debug_string_contains_ancestor_names_without_evaluating_lineage() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_map = Arc::clone(&calls);
    let source = Rdd::parallelize(vec![1, 2, 3], 2)
        .expect("source RDD")
        .map(move |value| {
            calls_by_map.fetch_add(1, Ordering::SeqCst);
            value + 1
        });
    source.set_name("source-rdd").expect("name source");

    let child = source
        .filter(|value| *value > 2)
        .set_name("filtered-rdd")
        .expect("name child")
        .clone();

    let debug = child.to_debug_string().expect("debug string");
    assert!(debug.contains("filtered-rdd"));
    assert!(
        debug.contains("source-rdd"),
        "Spark's toDebugString includes named ancestors: {debug}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    assert_eq!(child.collect().expect("collect child"), [3, 4]);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}
