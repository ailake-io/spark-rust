"""Accumulator behavior for RDD.saveAsTextFile against classic Spark."""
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
    for label, partitions, cached in [("single", 1, False), ("multi", 3, False), ("cached", 2, True)]:
        seen = sc.accumulator(0)
        def tick(value):
            seen.add(1)
            return value
        rdd = sc.parallelize(range(12), partitions).map(tick)
        if cached:
            rdd.cache()
        root = Path(tempfile.mkdtemp(prefix="rdd-save-text-"))
        path = root / "out"
        rdd.saveAsTextFile(str(path))
        parts = sorted(path.glob("part-*"))
        rows = sorted(int(line) for part in parts for line in part.read_text().splitlines())
        results[label] = {"rows": rows, "seen": seen.value, "parts": len(parts)}
        if cached:
            rdd.unpersist()
    expected = {key: {"rows": list(range(12)), "seen": 12}
                for key in ["single", "multi", "cached"]}
    observed = {key: {"rows": value["rows"], "seen": value["seen"]}
                for key, value in results.items()}
    assert observed == expected, (observed, expected)
    assert {key: value["parts"] for key, value in results.items()} == {
        "single": 1,
        "multi": 3,
        "cached": 2,
    }, results
    if os.environ.get("RDD_SAVE_TEXT_REPORT"):
        Path(os.environ["RDD_SAVE_TEXT_REPORT"]).write_text(json.dumps(results, indent=2) + "\n")
    print("RDD_SAVE_TEXT_ACCUMULATORS_OK", "classic" if classic else "native", flush=True)
finally:
    spark.stop()
