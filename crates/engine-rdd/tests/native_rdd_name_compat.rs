use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn set_name_returns_the_same_rdd_and_survives_clone_and_cache() {
    let source = Rdd::parallelize(vec![1, 2, 3], 2).expect("source RDD");
    let id = source.id();
    assert_eq!(source.name().expect("initial name"), None);

    let returned = source.set_name("primary-rdd").expect("setName");
    assert!(std::ptr::eq(returned, &source));
    assert_eq!(source.id(), id);
    assert_eq!(
        source.name().expect("named RDD"),
        Some("primary-rdd".to_owned())
    );

    let clone = source.clone();
    let cached = source.cache();
    assert_eq!(clone.id(), id);
    assert_eq!(cached.id(), id);
    assert_eq!(
        clone.name().expect("cloned name"),
        Some("primary-rdd".to_owned())
    );
    assert_eq!(
        cached.name().expect("cached name"),
        Some("primary-rdd".to_owned())
    );
}

#[test]
fn set_name_and_debug_string_do_not_evaluate_the_lineage() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_value = Arc::clone(&calls);
    let source = Rdd::parallelize(vec![1, 2, 3], 2)
        .expect("source RDD")
        .map(move |value| {
            calls_by_value.fetch_add(1, Ordering::SeqCst);
            value + 1
        });
    let id = source.id();
    assert_eq!(source.name().expect("transformed RDD name"), None);

    source.set_name("mapped-rdd").expect("setName child");
    assert_eq!(
        source.name().expect("child name"),
        Some("mapped-rdd".to_owned())
    );
    let debug = source.to_debug_string().expect("debug string");
    assert!(debug.contains("mapped-rdd"));
    assert!(debug.contains(&id.to_string()));
    assert!(debug.contains("2 partitions"));
    assert_eq!(source.id(), id);
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    assert_eq!(source.count().expect("lineage action"), 3);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[test]
fn named_empty_rdd_keeps_name_and_partition_count() {
    let empty = Rdd::<i32>::parallelize(Vec::new(), 4).expect("empty RDD");
    empty.set_name("empty-rdd").expect("name empty RDD");
    assert_eq!(
        empty.name().expect("empty name"),
        Some("empty-rdd".to_owned())
    );
    assert_eq!(empty.num_partitions(), 4);
    assert_eq!(empty.count().expect("empty count"), 0);
}
