use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn count_matches_spark_for_values_empty_partitions_and_empty_rdd() {
    let regular = Rdd::parallelize(vec![4, 4, -1, 9, 0, 0, 7, 2], 4).expect("regular RDD");
    assert_eq!(regular.count().expect("regular count"), 8);

    let sparse = Rdd::parallelize(vec![11, 12, 13], 5).expect("sparse RDD");
    assert_eq!(sparse.count().expect("sparse count"), 3);

    let empty = Rdd::<i32>::parallelize(Vec::new(), 3).expect("empty RDD");
    assert_eq!(empty.count().expect("empty count"), 0);

    let evaluated = Arc::new(AtomicUsize::new(0));
    let evaluated_by_partition = Arc::clone(&evaluated);
    let filtered = regular.map_partitions_with_index(move |partition_id, values| {
        evaluated_by_partition.fetch_add(1, Ordering::SeqCst);
        if partition_id % 2 == 0 {
            Vec::new()
        } else {
            values
        }
    });
    assert_eq!(filtered.count().expect("filtered count"), 4);
    assert_eq!(evaluated.load(Ordering::SeqCst), 4);
}
