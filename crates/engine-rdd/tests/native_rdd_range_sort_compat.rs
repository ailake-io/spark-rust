use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

type Row = (i32, &'static str);

fn repeated_key_rows() -> Vec<Row> {
    vec![
        (5, "five-a"),
        (1, "one-a"),
        (3, "three-a"),
        (2, "two-a"),
        (5, "five-b"),
        (1, "one-b"),
        (4, "four-a"),
        (3, "three-b"),
        (8, "eight-a"),
        (2, "two-b"),
        (6, "six-a"),
        (5, "five-c"),
    ]
}

fn sampled_ascending_ranges() -> Vec<Vec<i32>> {
    vec![
        (0..=22).collect(),
        (23..=50).collect(),
        (51..=79).collect(),
        (80..=100).collect(),
    ]
}

fn sampled_descending_ranges() -> Vec<Vec<i32>> {
    vec![
        (80..=100).rev().collect(),
        (51..=79).rev().collect(),
        (23..=50).rev().collect(),
        (0..=22).rev().collect(),
    ]
}

#[test]
fn sort_by_key_matches_spark_range_layout_for_repeated_keys_and_directions() {
    let ascending = Rdd::parallelize(repeated_key_rows(), 3)
        .expect("source RDD")
        .sort_by_key_with_partitions(4, true)
        .expect("ascending sortByKey");
    let ascending = ascending
        .collect_partitions()
        .expect("ascending partitions");
    assert_eq!(ascending.len(), 4);
    assert_eq!(
        ascending
            .iter()
            .map(|part| part.iter().map(|(key, _)| *key).collect::<Vec<_>>())
            .collect::<Vec<_>>(),
        vec![vec![1, 1, 2, 2], vec![3, 3, 4], vec![5, 5, 5], vec![6, 8]]
    );

    let descending = Rdd::parallelize(repeated_key_rows(), 3)
        .expect("source RDD")
        .sort_by_key_with_partitions(4, false)
        .expect("descending sortByKey");
    let descending = descending
        .collect_partitions()
        .expect("descending partitions");
    assert_eq!(descending.len(), 4);
    assert_eq!(
        descending
            .iter()
            .map(|part| part.iter().map(|(key, _)| *key).collect::<Vec<_>>())
            .collect::<Vec<_>>(),
        vec![vec![8, 6], vec![5, 5, 5], vec![4, 3, 3], vec![2, 2, 1, 1]]
    );
}

#[test]
fn sort_by_matches_spark_range_layout_for_repeated_keys_and_directions() {
    let ascending = Rdd::parallelize(repeated_key_rows(), 3)
        .expect("source RDD")
        .sort_by_with_partitions(4, |row| row.0, true)
        .expect("ascending sortBy");
    let ascending = ascending
        .collect_partitions()
        .expect("ascending partitions");
    assert_eq!(ascending.len(), 4);
    assert_eq!(
        ascending
            .iter()
            .map(|part| part.iter().map(|row| row.0).collect::<Vec<_>>())
            .collect::<Vec<_>>(),
        vec![vec![1, 1, 2, 2], vec![3, 3, 4], vec![5, 5, 5], vec![6, 8]]
    );

    let descending = Rdd::parallelize(repeated_key_rows(), 3)
        .expect("source RDD")
        .sort_by_with_partitions(4, |row| row.0, false)
        .expect("descending sortBy");
    let descending = descending
        .collect_partitions()
        .expect("descending partitions");
    assert_eq!(descending.len(), 4);
    assert_eq!(
        descending
            .iter()
            .map(|part| part.iter().map(|row| row.0).collect::<Vec<_>>())
            .collect::<Vec<_>>(),
        vec![vec![8, 6], vec![5, 5, 5], vec![4, 3, 3], vec![2, 2, 1, 1]]
    );
}

#[test]
fn sort_by_key_default_partition_layout_matches_spark() {
    let sorted = Rdd::parallelize(repeated_key_rows(), 3)
        .expect("source RDD")
        .sort_by_key(true)
        .collect_partitions()
        .expect("default sortByKey partitions");
    assert_eq!(sorted.len(), 3);
    assert_eq!(
        sorted
            .iter()
            .map(|part| part.iter().map(|(key, _)| *key).collect::<Vec<_>>())
            .collect::<Vec<_>>(),
        vec![vec![1, 1, 2, 2, 3, 3], vec![4, 5, 5, 5], vec![6, 8]]
    );

    let sorted = Rdd::parallelize(repeated_key_rows(), 3)
        .expect("source RDD")
        .sort_by(|row| row.0, true)
        .collect_partitions()
        .expect("default sortBy partitions");
    assert_eq!(sorted.len(), 3);
    assert_eq!(
        sorted
            .iter()
            .map(|part| part.iter().map(|row| row.0).collect::<Vec<_>>())
            .collect::<Vec<_>>(),
        vec![vec![1, 1, 2, 2, 3, 3], vec![4, 5, 5, 5], vec![6, 8]]
    );
}

#[test]
fn sort_by_key_matches_spark_sampled_ranges_with_seed_one() {
    let rows = (0..101).map(|key| (key, key)).collect::<Vec<_>>();
    let ascending = Rdd::parallelize(rows.clone(), 5)
        .expect("sampled source")
        .sort_by_key_with_partitions(4, true)
        .expect("ascending sampled sortByKey")
        .collect_partitions()
        .expect("ascending sampled partitions");
    assert_eq!(
        ascending
            .iter()
            .map(|part| part.iter().map(|(key, _)| *key).collect::<Vec<_>>())
            .collect::<Vec<_>>(),
        sampled_ascending_ranges()
    );

    let descending = Rdd::parallelize(rows, 5)
        .expect("sampled source")
        .sort_by_key_with_partitions(4, false)
        .expect("descending sampled sortByKey")
        .collect_partitions()
        .expect("descending sampled partitions");
    assert_eq!(
        descending
            .iter()
            .map(|part| part.iter().map(|(key, _)| *key).collect::<Vec<_>>())
            .collect::<Vec<_>>(),
        sampled_descending_ranges()
    );
}

#[test]
fn sort_by_matches_spark_sampled_ranges_with_seed_one() {
    let values = (0..101).collect::<Vec<_>>();
    let ascending = Rdd::parallelize(values.clone(), 5)
        .expect("sampled source")
        .sort_by_with_partitions(4, |key| *key, true)
        .expect("ascending sampled sortBy")
        .collect_partitions()
        .expect("ascending sampled partitions");
    assert_eq!(ascending, sampled_ascending_ranges());

    let descending = Rdd::parallelize(values, 5)
        .expect("sampled source")
        .sort_by_with_partitions(4, |key| *key, false)
        .expect("descending sampled sortBy")
        .collect_partitions()
        .expect("descending sampled partitions");
    assert_eq!(descending, sampled_descending_ranges());
}

#[test]
fn sort_by_key_matches_spark_sparse_and_empty_partition_counts() {
    let sparse = Rdd::parallelize(vec![(7, "seven-a"), (2, "two-a")], 5)
        .expect("sparse source")
        .sort_by_key_with_partitions(4, true)
        .expect("sparse sortByKey");
    assert_eq!(
        sparse.collect_partitions().expect("sparse partitions"),
        vec![vec![(2, "two-a")], vec![(7, "seven-a")], vec![], vec![]]
    );

    let sparse_descending = Rdd::parallelize(vec![(7, "seven-a"), (2, "two-a")], 5)
        .expect("sparse source")
        .sort_by_key_with_partitions(4, false)
        .expect("descending sparse sortByKey");
    assert_eq!(
        sparse_descending
            .collect_partitions()
            .expect("descending sparse partitions"),
        vec![vec![], vec![], vec![(7, "seven-a")], vec![(2, "two-a")]]
    );

    let empty = Rdd::<(i32, &'static str)>::parallelize(Vec::new(), 3)
        .expect("empty source")
        .sort_by_key_with_partitions(4, true)
        .expect("empty sortByKey");
    assert_eq!(empty.num_partitions(), 3);
    assert_eq!(
        empty.collect_partitions().expect("empty partitions"),
        vec![vec![], vec![], vec![]]
    );

    let empty_values = Rdd::<Row>::parallelize(Vec::new(), 3)
        .expect("empty source")
        .sort_by_with_partitions(4, |row| row.0, true)
        .expect("empty sortBy");
    assert_eq!(empty_values.num_partitions(), 3);
    assert_eq!(
        empty_values
            .collect_partitions()
            .expect("empty sortBy partitions"),
        vec![vec![], vec![], vec![]]
    );

    let empty_single = Rdd::<(i32, &'static str)>::parallelize(Vec::new(), 3)
        .expect("empty source")
        .sort_by_key_with_partitions(1, true)
        .expect("one-partition empty sortByKey");
    assert_eq!(empty_single.num_partitions(), 1);
    assert_eq!(
        empty_single
            .collect_partitions()
            .expect("empty single partition"),
        vec![vec![]]
    );
}

#[test]
fn sort_by_and_sort_by_key_match_spark_action_callback_timing() {
    let source_callbacks = Arc::new(AtomicUsize::new(0));
    let callbacks_in_map = Arc::clone(&source_callbacks);
    let sort_by_key = Rdd::parallelize((0_i32..12).collect(), 3)
        .expect("sortByKey source")
        .map(move |value| {
            callbacks_in_map.fetch_add(1, Ordering::SeqCst);
            (value, value)
        })
        .sort_by_key_with_partitions(4, true)
        .expect("sortByKey with four partitions");

    // Spark 4.3 evaluates count and range sampling while constructing a sort
    // with more than one output partition (two source passes), then executes
    // the shuffle source once on the first action. The shuffle is reused.
    assert_eq!(source_callbacks.load(Ordering::SeqCst), 24);
    sort_by_key.collect().expect("first sortByKey action");
    assert_eq!(source_callbacks.load(Ordering::SeqCst), 36);
    sort_by_key.collect().expect("repeated sortByKey action");
    assert_eq!(source_callbacks.load(Ordering::SeqCst), 36);

    let source_callbacks = Arc::new(AtomicUsize::new(0));
    let callbacks_in_map = Arc::clone(&source_callbacks);
    let key_callbacks = Arc::new(AtomicUsize::new(0));
    let callbacks_in_key = Arc::clone(&key_callbacks);
    let sort_by = Rdd::parallelize((0_i32..12).collect(), 3)
        .expect("sortBy source")
        .map(move |value| {
            callbacks_in_map.fetch_add(1, Ordering::SeqCst);
            value
        })
        .sort_by_with_partitions(
            4,
            move |value| {
                callbacks_in_key.fetch_add(1, Ordering::SeqCst);
                *value
            },
            true,
        )
        .expect("sortBy with four partitions");

    assert_eq!(source_callbacks.load(Ordering::SeqCst), 24);
    assert_eq!(key_callbacks.load(Ordering::SeqCst), 24);
    sort_by.collect().expect("first sortBy action");
    assert_eq!(source_callbacks.load(Ordering::SeqCst), 36);
    assert_eq!(key_callbacks.load(Ordering::SeqCst), 36);
    sort_by.collect().expect("repeated sortBy action");
    assert_eq!(source_callbacks.load(Ordering::SeqCst), 36);
    assert_eq!(key_callbacks.load(Ordering::SeqCst), 36);

    let source_callbacks = Arc::new(AtomicUsize::new(0));
    let callbacks_in_map = Arc::clone(&source_callbacks);
    let single_partition = Rdd::parallelize((0_i32..12).collect(), 3)
        .expect("single-partition sortByKey source")
        .map(move |value| {
            callbacks_in_map.fetch_add(1, Ordering::SeqCst);
            (value, value)
        })
        .sort_by_key_with_partitions(1, true)
        .expect("sortByKey with one partition");

    assert_eq!(source_callbacks.load(Ordering::SeqCst), 0);
    single_partition
        .collect()
        .expect("single-partition sortByKey action");
    assert_eq!(source_callbacks.load(Ordering::SeqCst), 12);

    let key_callbacks = Arc::new(AtomicUsize::new(0));
    let callbacks_in_key = Arc::clone(&key_callbacks);
    let single_partition = Rdd::parallelize((0_i32..12).collect(), 3)
        .expect("single-partition sortBy source")
        .sort_by_with_partitions(
            1,
            move |value| {
                callbacks_in_key.fetch_add(1, Ordering::SeqCst);
                *value
            },
            true,
        )
        .expect("sortBy with one partition");

    assert_eq!(key_callbacks.load(Ordering::SeqCst), 0);
    single_partition
        .collect()
        .expect("single-partition sortBy action");
    assert_eq!(key_callbacks.load(Ordering::SeqCst), 12);
}
