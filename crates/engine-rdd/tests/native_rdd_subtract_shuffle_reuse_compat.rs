use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn subtract_reuses_the_shuffle_across_actions() {
    let calls = Arc::new(AtomicUsize::new(0));
    let left = Rdd::parallelize(vec![1, 1, 2, 3, 4], 3)
        .expect("left RDD")
        .map({
            let calls = Arc::clone(&calls);
            move |value| {
                calls.fetch_add(1, Ordering::Relaxed);
                value
            }
        });
    let right = Rdd::parallelize(vec![2, 9, 9], 2).expect("right RDD").map({
        let calls = Arc::clone(&calls);
        move |value| {
            calls.fetch_add(1, Ordering::Relaxed);
            value
        }
    });
    let result = left
        .subtract_with_partitions(&right, 13)
        .expect("subtract with explicit partitions");

    assert_eq!(calls.load(Ordering::Relaxed), 0);
    let mut first = result.collect().expect("first subtract action");
    first.sort_unstable();
    assert_eq!(first, [1, 1, 3, 4]);
    assert_eq!(calls.load(Ordering::Relaxed), 8);

    let mut second = result.collect().expect("second subtract action");
    second.sort_unstable();
    assert_eq!(second, first);
    assert_eq!(calls.load(Ordering::Relaxed), 8);
}
