use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn local_checkpoint_matches_spark_lazy_state_transitions() {
    let evaluations = Arc::new(AtomicUsize::new(0));
    let evaluations_in_map = Arc::clone(&evaluations);
    let source = Rdd::parallelize(vec![1_i32, 2, 3, 4], 2)
        .expect("source RDD")
        .map(move |value| {
            evaluations_in_map.fetch_add(1, Ordering::SeqCst);
            value * 10
        });

    let checkpoint = source.local_checkpoint().expect("local checkpoint");
    let calls_after_mark = evaluations.load(Ordering::SeqCst);
    let local_after_mark = checkpoint.is_locally_checkpointed();
    let checkpointed_after_mark = checkpoint.is_checkpointed();
    let first = checkpoint.collect().expect("first checkpoint read");
    let calls_after_first = evaluations.load(Ordering::SeqCst);
    let checkpointed_after_first = checkpoint.is_checkpointed();
    let repeated = checkpoint.collect().expect("repeated checkpoint read");
    let calls_after_repeat = evaluations.load(Ordering::SeqCst);

    assert_eq!(first, [10, 20, 30, 40]);
    assert_eq!(repeated, first);

    // Spark 4.3.0 local[2] reference: before and immediately after
    // localCheckpoint(), calls=0, local=true, checkpointed=false; the first
    // collect runs four callbacks and changes checkpointed to true; a second
    // collect leaves calls=4.
    assert_eq!(
        (
            calls_after_mark,
            local_after_mark,
            checkpointed_after_mark,
            calls_after_first,
            checkpointed_after_first,
            calls_after_repeat,
        ),
        (0, true, false, 4, true, 4),
        "local checkpoint state and callback counts match Spark 4.3.0"
    );
}

#[test]
fn local_checkpoint_is_lazy_and_shared_with_aliases_before_a_partial_action() {
    let partition_evaluations = Arc::new(AtomicUsize::new(0));
    let partition_evaluations_by_map = Arc::clone(&partition_evaluations);
    let source = Rdd::parallelize(vec![1_i32, 2, 3, 4], 2)
        .expect("source RDD")
        .map_partitions_with_index(move |_partition, values| {
            partition_evaluations_by_map.fetch_add(1, Ordering::SeqCst);
            values.into_iter().map(|value| value * 10).collect()
        });
    let alias = source.clone();

    let checkpoint = alias.local_checkpoint().expect("mark local checkpoint");
    assert_eq!(partition_evaluations.load(Ordering::SeqCst), 0);
    assert!(source.is_locally_checkpointed());
    assert!(alias.is_locally_checkpointed());
    assert!(checkpoint.is_locally_checkpointed());
    assert!(!source.is_checkpointed());
    assert!(!alias.is_checkpointed());
    assert!(!checkpoint.is_checkpointed());

    assert_eq!(alias.take(1).expect("partial first action"), [10]);
    assert_eq!(partition_evaluations.load(Ordering::SeqCst), 1);
    assert!(!source.is_checkpointed());
    assert!(!alias.is_checkpointed());
    assert!(!checkpoint.is_checkpointed());

    assert_eq!(
        source.collect().expect("collect original alias"),
        [10, 20, 30, 40]
    );
    assert_eq!(partition_evaluations.load(Ordering::SeqCst), 3);
    assert!(source.is_checkpointed());
    assert!(alias.is_checkpointed());
    assert!(checkpoint.is_checkpointed());
    assert_eq!(
        checkpoint.collect().expect("collect checkpoint alias"),
        [10, 20, 30, 40]
    );
    assert_eq!(partition_evaluations.load(Ordering::SeqCst), 3);
}

#[test]
fn local_checkpoint_reuses_a_fully_materialized_cache_across_aliases() {
    let partition_evaluations = Arc::new(AtomicUsize::new(0));
    let partition_evaluations_by_map = Arc::clone(&partition_evaluations);
    let source = Rdd::parallelize(vec![1_i32, 2, 3, 4], 2)
        .expect("source RDD")
        .map_partitions_with_index(move |_partition, values| {
            partition_evaluations_by_map.fetch_add(1, Ordering::SeqCst);
            values.into_iter().map(|value| value * 10).collect()
        });
    let alias = source.clone();
    let cached = source.cache();

    assert_eq!(partition_evaluations.load(Ordering::SeqCst), 0);
    assert_eq!(
        cached.collect().expect("materialize cache"),
        [10, 20, 30, 40]
    );
    assert_eq!(partition_evaluations.load(Ordering::SeqCst), 2);

    let checkpoint = alias.local_checkpoint().expect("mark local checkpoint");
    assert_eq!(partition_evaluations.load(Ordering::SeqCst), 2);
    assert!(source.is_locally_checkpointed());
    assert!(cached.is_locally_checkpointed());
    assert!(checkpoint.is_locally_checkpointed());
    assert!(!source.is_checkpointed());
    assert!(!cached.is_checkpointed());
    assert!(!checkpoint.is_checkpointed());

    assert_eq!(
        checkpoint.collect().expect("first post-mark action"),
        [10, 20, 30, 40]
    );
    assert_eq!(partition_evaluations.load(Ordering::SeqCst), 2);
    // Spark 4.3.0 keeps the already materialized cache and does not run the
    // lineage again to write local checkpoint blocks. Consequently the
    // checkpoint remains locally marked but is not reported as checkpointed.
    assert!(!source.is_checkpointed());
    assert!(!cached.is_checkpointed());
    assert!(!checkpoint.is_checkpointed());

    assert_eq!(
        source.collect().expect("repeated source alias action"),
        [10, 20, 30, 40]
    );
    assert_eq!(partition_evaluations.load(Ordering::SeqCst), 2);
    assert!(!source.is_checkpointed());
    assert!(!cached.is_checkpointed());
    assert!(!checkpoint.is_checkpointed());
}
