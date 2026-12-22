use engine_rdd::Rdd;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn id_is_stable_unique_for_new_lineage_and_does_not_evaluate_it() {
    let source = Rdd::parallelize(vec![1, 2, 3], 2).expect("source RDD");
    let source_id = source.id();
    let source_clone = source.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_value = Arc::clone(&calls);
    let mapped = source.map(move |value| {
        calls_by_value.fetch_add(1, Ordering::SeqCst);
        value + 1
    });
    let mapped_id = mapped.id();
    let second_map = source.map(|value| value + 2);
    let cached = mapped.cache();

    assert_eq!(source_clone.id(), source_id);
    assert_eq!(source.id(), source_id);
    assert_eq!(mapped.id(), cached.id());
    assert_eq!(mapped.id(), mapped.id());
    assert_ne!(mapped.id(), source_id);
    assert_ne!(second_map.id(), source_id);
    assert_ne!(second_map.id(), mapped.id());
    assert_eq!(
        HashSet::from([source.id(), mapped.id(), second_map.id()]).len(),
        3
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    assert_eq!(mapped.count().expect("mapped action"), 3);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(mapped.id(), mapped_id);
}
