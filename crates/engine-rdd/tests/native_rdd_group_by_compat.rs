use engine_rdd::{Rdd, RddPartitioner};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Clone, Copy)]
struct EvenOddPartitioner;

impl RddPartitioner<i32> for EvenOddPartitioner {
    fn num_partitions(&self) -> usize {
        2
    }

    fn get_partition(&self, key: &i32) -> usize {
        key.rem_euclid(2) as usize
    }
}

fn normalized(mut groups: Vec<(i32, Vec<i32>)>) -> Vec<(i32, Vec<i32>)> {
    for (_, values) in &mut groups {
        values.sort_unstable();
    }
    groups.sort_by_key(|(key, _)| *key);
    groups
}

#[test]
fn group_by_is_lazy_groups_all_values_and_reuses_shuffle_across_actions() {
    let source = Rdd::parallelize(vec![1, 2, 3, 4, 5, 6, 7], 4).expect("source RDD");
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_group = Arc::clone(&calls);
    let grouped = source.group_by(move |value| {
        calls_by_group.fetch_add(1, Ordering::SeqCst);
        value % 3
    });

    assert_eq!(grouped.num_partitions(), 4);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        normalized(grouped.collect().expect("groupBy output")),
        vec![(0, vec![3, 6]), (1, vec![1, 4, 7]), (2, vec![2, 5])]
    );
    assert_eq!(calls.load(Ordering::SeqCst), 7);
    assert_eq!(grouped.count().expect("repeated groupBy action"), 3);
    assert_eq!(calls.load(Ordering::SeqCst), 7);
}

#[test]
fn group_by_supports_explicit_counts_and_custom_partitioners() {
    let source = Rdd::parallelize(vec![1, 2, 3, 4, 5, 6, 7], 4).expect("source RDD");
    let explicit = source
        .group_by_with_partitions(5, |value| value % 3)
        .expect("explicit groupBy partitions");
    assert_eq!(explicit.num_partitions(), 5);
    assert_eq!(
        normalized(explicit.collect().expect("explicit groupBy")),
        vec![(0, vec![3, 6]), (1, vec![1, 4, 7]), (2, vec![2, 5])]
    );
    let zero_calls = Arc::new(AtomicUsize::new(0));
    let calls_by_zero_group = Arc::clone(&zero_calls);
    let zero_group = source
        .group_by_with_partitions(0, move |value| {
            calls_by_zero_group.fetch_add(1, Ordering::SeqCst);
            *value
        })
        .expect("zero-partition groupBy");
    assert_eq!(zero_group.num_partitions(), 0);
    assert!(
        zero_group
            .collect()
            .expect("zero-partition groupBy action")
            .is_empty()
    );
    assert_eq!(zero_calls.load(Ordering::SeqCst), 0);

    let custom = source
        .group_by_with_partitioner(EvenOddPartitioner, |value| value % 3)
        .expect("custom groupBy partitioner");
    let mut partitions = custom.collect_partitions().expect("custom partitions");
    for partition in &mut partitions {
        for (_, values) in partition.iter_mut() {
            values.sort_unstable();
        }
        partition.sort_by_key(|(key, _)| *key);
    }
    assert_eq!(
        partitions,
        vec![
            vec![(0, vec![3, 6]), (2, vec![2, 5])],
            vec![(1, vec![1, 4, 7])],
        ]
    );
}

#[test]
fn group_by_and_group_by_key_preserve_empty_and_zero_partition_results() {
    let empty = Rdd::<i32>::parallelize(Vec::new(), 4).expect("empty RDD");
    let grouped = empty.group_by(|value| value % 3);
    assert_eq!(grouped.num_partitions(), 4);
    assert!(grouped.collect().expect("empty groupBy").is_empty());

    let keyed = Rdd::parallelize(vec![(1, "a"), (1, "b")], 2).expect("pair RDD");
    let zero_group_by_key = keyed
        .group_by_key_with_partitions(0)
        .expect("zero-partition groupByKey");
    assert_eq!(zero_group_by_key.num_partitions(), 0);
    assert!(
        zero_group_by_key
            .collect()
            .expect("zero-partition groupByKey action")
            .is_empty()
    );
}

#[test]
fn group_by_key_computes_each_parent_once_for_all_output_partitions() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_map = Arc::clone(&calls);
    let pairs = Rdd::parallelize(vec![1, 2, 3, 4, 5, 6, 7], 4)
        .expect("source RDD")
        .map(move |value| {
            calls_by_map.fetch_add(1, Ordering::SeqCst);
            (value % 3, value)
        });
    let grouped = pairs.group_by_key();

    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        normalized(grouped.collect().expect("groupByKey output")),
        vec![(0, vec![3, 6]), (1, vec![1, 4, 7]), (2, vec![2, 5])]
    );
    assert_eq!(calls.load(Ordering::SeqCst), 7);
}
