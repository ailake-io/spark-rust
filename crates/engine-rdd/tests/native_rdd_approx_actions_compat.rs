use engine_rdd::{BoundedDouble, Rdd};
use std::sync::Mutex;
use std::thread;
use std::time::Duration;

static APPROX_TEST_LOCK: Mutex<()> = Mutex::new(());

fn assert_exact(actual: BoundedDouble, expected: f64) {
    assert_eq!(actual.mean, expected);
    assert_eq!(actual.confidence, 1.0);
    assert_eq!(actual.low, expected);
    assert_eq!(actual.high, expected);
}

#[test]
fn approximate_actions_return_exact_bounds_when_all_partitions_finish() {
    let _guard = APPROX_TEST_LOCK.lock().expect("approx test lock");
    let values = Rdd::parallelize((1..=8).map(f64::from).collect(), 4).expect("source RDD");

    assert_exact(
        values.count_approx(60_000, 0.8).expect("approximate count"),
        8.0,
    );
    assert_exact(
        values.sum_approx(60_000, 0.8).expect("approximate sum"),
        36.0,
    );
    assert_exact(
        values.mean_approx(60_000, 0.8).expect("approximate mean"),
        4.5,
    );
}

#[test]
fn approximate_actions_return_exact_zero_for_empty_partitions() {
    let _guard = APPROX_TEST_LOCK.lock().expect("approx test lock");
    let empty = Rdd::<f64>::parallelize(Vec::new(), 4).expect("empty RDD");

    assert_exact(
        empty.count_approx(60_000, 0.8).expect("approximate count"),
        0.0,
    );
    assert_exact(empty.sum_approx(60_000, 0.8).expect("approximate sum"), 0.0);
    assert_exact(
        empty.mean_approx(60_000, 0.8).expect("approximate mean"),
        0.0,
    );
}

#[test]
fn approximate_actions_have_unbounded_initial_intervals_after_short_timeouts() {
    let _guard = APPROX_TEST_LOCK.lock().expect("approx test lock");
    let source = Rdd::parallelize(vec![1.0_f64, 2.0, 3.0, 4.0], 4).expect("source RDD");
    let delayed = source.map_partitions(|partition| {
        thread::sleep(Duration::from_millis(50));
        partition
    });

    for timeout_ms in [0, 10] {
        let count = delayed
            .count_approx(timeout_ms, 0.8)
            .expect("approximate count");
        assert_eq!(count.mean, 0.0, "timeout {timeout_ms} ms");
        assert_eq!(count.confidence, 0.0, "timeout {timeout_ms} ms");
        assert_eq!(count.low, f64::NEG_INFINITY, "timeout {timeout_ms} ms");
        assert_eq!(count.high, f64::INFINITY, "timeout {timeout_ms} ms");

        let sum = delayed
            .sum_approx(timeout_ms, 0.8)
            .expect("approximate sum");
        assert_eq!(sum.mean, 0.0, "timeout {timeout_ms} ms");
        assert_eq!(sum.confidence, 0.0, "timeout {timeout_ms} ms");
        assert_eq!(sum.low, f64::NEG_INFINITY, "timeout {timeout_ms} ms");
        assert_eq!(sum.high, f64::INFINITY, "timeout {timeout_ms} ms");

        let mean = delayed
            .mean_approx(timeout_ms, 0.8)
            .expect("approximate mean");
        assert_eq!(mean.mean, 0.0, "timeout {timeout_ms} ms");
        assert_eq!(mean.confidence, 0.0, "timeout {timeout_ms} ms");
        assert_eq!(mean.low, f64::NEG_INFINITY, "timeout {timeout_ms} ms");
        assert_eq!(mean.high, f64::INFINITY, "timeout {timeout_ms} ms");
    }

    // Let already-running local partition callbacks finish after their timeout.
    thread::sleep(Duration::from_millis(60));
}

#[test]
fn approximate_actions_match_spark_after_one_partition_completes() {
    let _guard = APPROX_TEST_LOCK.lock().expect("approx test lock");
    let source = Rdd::parallelize((1..=16).map(f64::from).collect(), 4).expect("source RDD");
    let delayed = source.map_partitions_with_index(|partition, values| {
        if partition != 0 {
            thread::sleep(Duration::from_millis(1_000));
        }
        values
    });

    let count = delayed.count_approx(100, 0.8).expect("approximate count");
    assert_eq!(count.mean, 16.0);
    assert_eq!(count.confidence, 0.8);
    assert_eq!(count.low, f64::NEG_INFINITY);
    assert_eq!(count.high, f64::INFINITY);

    let sum = delayed.sum_approx(100, 0.8).expect("approximate sum");
    assert_eq!(sum.mean, 40.0);
    assert_eq!(sum.confidence, 0.8);
    assert_eq!(sum.low, f64::NEG_INFINITY);
    assert_eq!(sum.high, f64::INFINITY);

    let mean = delayed.mean_approx(100, 0.8).expect("approximate mean");
    assert_eq!(mean.mean, 2.5);
    assert_eq!(mean.confidence, 0.8);
    assert!((mean.low - 1.4428405654644856).abs() < 1e-9, "{mean:?}");
    assert!((mean.high - 3.5571594345355146).abs() < 1e-9, "{mean:?}");
    thread::sleep(Duration::from_millis(1_100));
}

#[test]
fn approximate_actions_match_spark_after_two_partitions_complete() {
    let _guard = APPROX_TEST_LOCK.lock().expect("approx test lock");
    let source = Rdd::parallelize((1..=16).map(f64::from).collect(), 4).expect("source RDD");
    let delayed = source.map_partitions_with_index(|partition, values| {
        if partition >= 2 {
            thread::sleep(Duration::from_millis(1_000));
        }
        values
    });

    let count = delayed.count_approx(100, 0.8).expect("approximate count");
    assert_eq!(count.mean, 16.0);
    assert_eq!(count.confidence, 0.8);
    assert!((count.low - -8.62146829740281).abs() < 1e-9, "{count:?}");
    assert!((count.high - 40.621468297402814).abs() < 1e-9, "{count:?}");

    let sum = delayed.sum_approx(100, 0.8).expect("approximate sum");
    assert_eq!(sum.mean, 72.0);
    assert_eq!(sum.confidence, 0.8);
    assert!((sum.low - -58.8648990625077).abs() < 1e-9, "{sum:?}");
    assert!((sum.high - 202.8648990625077).abs() < 1e-9, "{sum:?}");

    let mean = delayed.mean_approx(100, 0.8).expect("approximate mean");
    assert_eq!(mean.mean, 4.5);
    assert_eq!(mean.confidence, 0.8);
    assert!((mean.low - 3.2746399342367667).abs() < 1e-9, "{mean:?}");
    assert!((mean.high - 5.725360065763233).abs() < 1e-9, "{mean:?}");
    thread::sleep(Duration::from_millis(1_100));
}
