"""Cartesian accumulator behavior compared with Spark classic."""
import json
import os
import tempfile
from pathlib import Path
from pyspark.sql import SparkSession

classic = os.environ.get("CLASSIC_RDD") == "1"
if not classic:
    import spark_rust_rdd
    spark_rust_rdd.install()
spark = (SparkSession.builder.master("local[2]") if classic else SparkSession.builder.remote(
    os.environ.get("SPARK_REMOTE", "sc://127.0.0.1:15019")
)).getOrCreate()
results = {}
try:
    sc = spark.sparkContext
    for label, cache_left, cache_right in [("both", False, False), ("cached_left", True, False), ("cached_both", True, True)]:
        left_seen, right_seen = sc.accumulator(0), sc.accumulator(0)
        def tick_left(value):
            left_seen.add(1)
            return value
        def tick_right(value):
            right_seen.add(1)
            return value
        left = sc.parallelize([1, 2, 3], 2).map(tick_left)
        right = sc.parallelize(["a", "b"], 2).map(tick_right)
        if cache_left:
            left.cache()
        if cache_right:
            right.cache()
        pairs = sorted(left.cartesian(right).collect())
        results[label] = {"pairs": pairs, "left": left_seen.value, "right": right_seen.value}
    expected = ({
        "both": {"left": 6, "right": 6},
        "cached_left": {"left": 3, "right": 6},
        "cached_both": {"left": 3, "right": 2},
    } if classic else {
        "both": {"left": 3, "right": 2},
        "cached_left": {"left": 3, "right": 2},
        "cached_both": {"left": 3, "right": 2},
    })
    assert all([list(pair) for pair in value["pairs"]] == [[x, y] for x in (1, 2, 3) for y in ("a", "b")]
               and {side: value[side] for side in ("left", "right")} == expected[label]
               for label, value in results.items()), results
    if os.environ.get("RDD_CARTESIAN_REPORT"):
        Path(os.environ["RDD_CARTESIAN_REPORT"]).write_text(json.dumps(results, indent=2) + "\n")
    print("RDD_CARTESIAN_ACCUMULATORS", "classic" if classic else "native", json.dumps(results), flush=True)
finally:
    spark.stop()
