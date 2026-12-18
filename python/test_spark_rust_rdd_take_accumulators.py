"""Differential regressions for integer take/first/isEmpty and accumulator deltas.

CLASSIC_RDD=1 uses Spark classic; otherwise SPARK_REMOTE selects native Connect.
RDD_TAKE_REPORT optionally records the same observations for comparison.
"""
import json
import os
from pathlib import Path

from pyspark import AccumulatorParam
from pyspark.sql import SparkSession

classic = os.environ.get("CLASSIC_RDD") == "1"
if not classic:
    import spark_rust_rdd
    spark_rust_rdd.install()

spark = (SparkSession.builder.master("local[1]") if classic else SparkSession.builder.remote(
    os.environ.get("SPARK_REMOTE", "sc://127.0.0.1:15019")
)).getOrCreate()
results = {}


class ListParam(AccumulatorParam):
    def zero(self, value):
        return []

    def addInPlace(self, left, right):
        return left + right


try:
    sc = spark.sparkContext

    def check(name, action, limit=None, empty=False, filtered=False, expanded=False):
        seen = sc.accumulator(0)

        def tick(value):
            seen.add(1)
            return value

        rdd = sc.parallelize(range(6), 1).map(tick)
        if empty:
            rdd = rdd.filter(lambda _: False)
        if filtered:
            rdd = rdd.filter(lambda x: x % 2 == 0)
        if expanded:
            rdd = rdd.flatMap(lambda x: [x, x])
        try:
            value = rdd.take(limit) if action == "take" else getattr(rdd, action)()
        except ValueError:
            if not (empty and action == "first"):
                raise
            value = "EMPTY_FIRST_ERROR"
        results[name] = {"value": value, "seen": seen.value}

    for n in (0, -1, 1, 3, 6, 20):
        check("take_" + str(n), "take", n)
    check("first", "first")
    check("isEmpty_false", "isEmpty")
    check("empty_take", "take", 1, empty=True)
    check("empty_first", "first", empty=True)
    check("isEmpty_true", "isEmpty", empty=True)
    check("filter_prefix", "take", 2, filtered=True)
    check("flatmap_prefix", "take", 3, expanded=True)

    for first_empty, limit in ((False, 1), (True, 1), (True, 3)):
        visited = sc.accumulator([], ListParam())
        seen = sc.accumulator(0)

        def partition_values(index, values):
            visited.add([index])
            if first_empty and index == 0:
                return iter(())
            return iter([index * 10, index * 10 + 1])

        def tick_partition(value):
            seen.add(1)
            return value

        rdd = sc.parallelize([], 4).mapPartitionsWithIndex(partition_values).map(tick_partition)
        value = rdd.take(limit)
        results[f"partitions_{first_empty}_{limit}"] = {
            "value": value, "seen": seen.value, "visited": sorted(visited.value),
        }

    touched = sc.accumulator(0)

    def fail_unvisited(index, values):
        touched.add(1)
        if index:
            raise RuntimeError("take must not execute this partition")
        return iter([7, 8])

    rdd = sc.parallelize([], 4).mapPartitionsWithIndex(fail_unvisited)
    results["unvisited_raises"] = {"value": rdd.take(1), "seen": touched.value}

    cached_seen = sc.accumulator(0)
    downstream_seen = sc.accumulator(0)

    def cached_tick(x):
        cached_seen.add(1)
        return x

    def downstream_tick(x):
        downstream_seen.add(1)
        return x

    cached = sc.parallelize(range(5), 1).map(cached_tick).cache()
    derived = cached.map(downstream_tick)
    values = [derived.take(1), cached_seen.value, downstream_seen.value,
              derived.take(2), cached_seen.value, downstream_seen.value]
    # A full collect must also avoid replaying the cached update event.
    values += [cached.collect(), cached_seen.value]
    cached.unpersist()
    values += [cached.take(1), cached_seen.value]
    results["cached_boundary"] = values

    repeated = sc.accumulator(0)

    def repeat_tick(x):
        repeated.add(1)
        return x

    rdd = sc.parallelize(range(4), 1).map(repeat_tick)
    results["repeated_actions"] = [rdd.take(1), repeated.value, rdd.take(2), repeated.value]

    seen = sc.accumulator([], ListParam())

    def list_tick(x):
        seen.add([x])
        return x

    results["custom_param"] = {"value": sc.parallelize(range(6), 1).map(list_tick).take(2), "seen": seen.value}

    large_seen = sc.accumulator(0)

    def large_tick(x):
        large_seen.add(1)
        return x

    results["larger_than_batch"] = {"value": sc.parallelize(range(10000), 1).map(large_tick).take(1), "seen": large_seen.value}

    failed = sc.accumulator(0)

    def fail_task(x):
        failed.add(1)
        raise RuntimeError("intentional failed task")

    try:
        sc.parallelize([1], 1).map(fail_task).take(1)
    except Exception:
        results["failed_task"] = {"error": True, "seen": failed.value}
    else:
        raise AssertionError("failing take task was accepted")

    finalized = sc.accumulator(0)

    def with_finalizer(values):
        try:
            for value in values:
                finalized.add(1)
                yield value
        finally:
            finalized.add(100)

    results["generator_finalizer"] = {
        "value": sc.parallelize(range(5), 1).mapPartitions(with_finalizer).take(1),
        "seen": finalized.value,
    }

    for boundary in ("union", "coalesce", "shuffle"):
        boundary_seen = sc.accumulator(0)

        def boundary_tick(x):
            boundary_seen.add(1)
            return x

        if boundary == "union":
            rdd = sc.parallelize(range(5), 1).map(boundary_tick).union(sc.parallelize([99], 1))
        else:
            rdd = sc.parallelize([], 2).mapPartitionsWithIndex(
                lambda index, _: iter([index * 10, index * 10 + 1])
            ).map(boundary_tick)
            rdd = rdd.coalesce(1) if boundary == "coalesce" else rdd.repartition(1)
        value = rdd.take(1)
        if boundary == "shuffle":
            # Shuffle output order is not a contract of this comparison.
            results["boundary_" + boundary] = {
                "valid_single_value": len(value) == 1 and value[0] in [0, 1, 10, 11],
                "seen": boundary_seen.value,
            }
        else:
            results["boundary_" + boundary] = {"value": value, "seen": boundary_seen.value}

    expected = {
        "boundary_union": {"value": [0], "seen": 5},
        "boundary_coalesce": {"value": [0], "seen": 4},
        "boundary_shuffle": {"valid_single_value": True, "seen": 4},
        "generator_finalizer": {"value": [0], "seen": 101},
        "take_0": {"value": [], "seen": 0}, "take_-1": {"value": [], "seen": 0},
        "take_1": {"value": [0], "seen": 1}, "take_3": {"value": [0, 1, 2], "seen": 3},
        "take_6": {"value": list(range(6)), "seen": 6}, "take_20": {"value": list(range(6)), "seen": 6},
        "first": {"value": 0, "seen": 1}, "isEmpty_false": {"value": False, "seen": 1},
        "empty_take": {"value": [], "seen": 6}, "empty_first": {"value": "EMPTY_FIRST_ERROR", "seen": 6},
        "isEmpty_true": {"value": True, "seen": 6},
        "filter_prefix": {"value": [0, 2], "seen": 3}, "flatmap_prefix": {"value": [0, 0, 1], "seen": 2},
        "partitions_False_1": {"value": [0], "seen": 1, "visited": [0]},
        "partitions_True_1": {"value": [10], "seen": 3, "visited": [0, 1, 2, 3]},
        "partitions_True_3": {"value": [10, 11, 20], "seen": 6, "visited": [0, 1, 2, 3]},
        "unvisited_raises": {"value": [7], "seen": 1},
        "cached_boundary": [[0], 5, 1, [0, 1], 5, 3, list(range(5)), 5, [0], 6],
        "repeated_actions": [[0], 1, [0, 1], 3],
        "custom_param": {"value": [0, 1], "seen": [0, 1]},
        "larger_than_batch": {"value": [0], "seen": 1}, "failed_task": {"error": True, "seen": 0},
    }
    assert results == expected, {key: (value, expected[key]) for key, value in results.items() if value != expected[key]}
    report = os.environ.get("RDD_TAKE_REPORT")
    if report:
        Path(report).write_text(json.dumps(results, indent=2) + "\n")
    print("RDD_TAKE_ACCUMULATORS_OK", "classic" if classic else "native", len(results), flush=True)
finally:
    spark.stop()
