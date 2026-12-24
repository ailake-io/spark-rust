use engine_rdd::{Rdd, RddError, RddPartitioner};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn to_local_iterator_is_lazy_preserves_partition_order_and_recomputes() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_value = Arc::clone(&calls);
    let source = Rdd::parallelize(vec![10, 20, 30, 40, 50], 3)
        .expect("source RDD")
        .map(move |value| {
            calls_by_value.fetch_add(1, Ordering::SeqCst);
            value
        });

    let mut iterator = source.to_local_iterator();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(iterator.next(), Some(Ok(10)));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        iterator
            .collect::<Result<Vec<_>, _>>()
            .expect("remaining rows"),
        [20, 30, 40, 50]
    );
    assert_eq!(calls.load(Ordering::SeqCst), 5);

    assert_eq!(
        source
            .to_local_iterator()
            .collect::<Result<Vec<_>, _>>()
            .expect("repeated iterator"),
        [10, 20, 30, 40, 50]
    );
    assert_eq!(calls.load(Ordering::SeqCst), 10);
}

#[test]
fn to_local_iterator_evaluates_empty_partitions_and_prefetch_keeps_results() {
    let empty = Rdd::<i32>::parallelize(Vec::new(), 4).expect("empty RDD");
    let empty_calls = Arc::new(AtomicUsize::new(0));
    let calls_by_partition = Arc::clone(&empty_calls);
    let mapped_empty = empty.map_partitions(move |values| {
        calls_by_partition.fetch_add(1, Ordering::SeqCst);
        values
    });
    assert_eq!(
        mapped_empty
            .to_local_iterator()
            .collect::<Result<Vec<_>, _>>()
            .expect("empty iterator"),
        []
    );
    assert_eq!(empty_calls.load(Ordering::SeqCst), 4);

    for prefetch in [false, true] {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_by_value = Arc::clone(&calls);
        let source = Rdd::parallelize(vec![1, 2, 3, 4, 5], 3)
            .expect("prefetch source")
            .map(move |value| {
                calls_by_value.fetch_add(1, Ordering::SeqCst);
                value
            });
        let mut iterator = source
            .to_local_iterator_with_prefetch(prefetch)
            .expect("iterator construction");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(iterator.next(), Some(Ok(1)));
        assert!(calls.load(Ordering::SeqCst) >= 1);
        let remaining = iterator.collect::<Result<Vec<_>, _>>();
        let mut output = vec![1];
        output.extend(remaining.expect("prefetched values"));
        assert_eq!(output, [1, 2, 3, 4, 5]);
    }
}

struct OutOfRangePartitioner;

impl RddPartitioner<i32> for OutOfRangePartitioner {
    fn num_partitions(&self) -> usize {
        2
    }

    fn get_partition(&self, _key: &i32) -> usize {
        2
    }
}

#[test]
fn to_local_iterator_yields_a_partition_error_once_then_stops() {
    for prefetch in [false, true] {
        let partitioned = Rdd::parallelize(vec![(1, 10)], 1)
            .expect("pair RDD")
            .partition_by_partitioner(OutOfRangePartitioner)
            .expect("positive partition count");
        let mut iterator = partitioned
            .to_local_iterator_with_prefetch(prefetch)
            .expect("iterator construction");

        assert_eq!(
            iterator.next(),
            Some(Err(RddError::InvalidPartitionIndex {
                partition: 2,
                partition_count: 2,
            }))
        );
        assert_eq!(iterator.next(), None);
    }
}
