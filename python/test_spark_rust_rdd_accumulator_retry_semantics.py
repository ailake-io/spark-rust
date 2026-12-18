"""Failure, repeated action, and cached event behavior versus Spark classic."""
import json
import os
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
    failed = sc.accumulator(0)
    def fail_after_update(value):
        failed.add(1)
        if value == 2:
            raise RuntimeError("expected task failure")
        return value
    try:
        sc.parallelize(range(4), 2).map(fail_after_update).collect()
        raise AssertionError("action should fail")
    except Exception as error:
        assert "expected task failure" in str(error) or "PythonException" in str(error) or "UDF" in str(error), repr(error)
    results["failed_action"] = failed.value

    repeated = sc.accumulator(0)
    def tick(value):
        repeated.add(1)
        return value
    uncached = sc.parallelize(range(4), 2).map(tick)
    uncached.collect()
    after_first = repeated.value
    uncached.collect()
    results["uncached_repeat"] = [after_first, repeated.value]

    cached = sc.parallelize(range(4), 2).map(tick).cache()
    cached.collect()
    after_materialize = repeated.value
    cached.collect()
    results["cached_repeat"] = [after_materialize, repeated.value]
    cached.unpersist()

    expected = {"failed_action": 0, "uncached_repeat": [4, 8], "cached_repeat": [12, 12]}
    assert results == expected, (results, expected)
    if os.environ.get("RDD_RETRY_REPORT"):
        Path(os.environ["RDD_RETRY_REPORT"]).write_text(json.dumps(results, indent=2) + "\n")
    print("RDD_ACCUMULATOR_RETRY_SEMANTICS_OK", "classic" if classic else "native", json.dumps(results), flush=True)
finally:
    spark.stop()
