"""RDD.toDF accumulator differential checks; CLASSIC_RDD=1 selects Spark classic."""
import json
import os
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, LongType

classic = os.environ.get("CLASSIC_RDD") == "1"
if not classic:
    import spark_rust_rdd
    spark_rust_rdd.install()
spark = (SparkSession.builder.master("local[1]") if classic else SparkSession.builder.remote(
    os.environ.get("SPARK_REMOTE", "sc://127.0.0.1:15019")
)).getOrCreate()
results = {}
try:
    sc = spark.sparkContext
    for case in ["count", "collect", "filter", "aggregate", "projection", "limit0", "limit1", "limit5", "limit20", "inferred", "schema_only", "repeat", "cached_rdd", "shuffle", "union", "cached_df"]:
        seen = sc.accumulator(0)

        def tick(value):
            seen.add(1)
            return (value,)

        rdd = sc.parallelize(range(5), 1).map(tick)
        if case == "cached_rdd":
            rdd.cache()
        elif case == "shuffle":
            rdd = rdd.repartition(1)
        elif case == "union":
            rdd = rdd.union(sc.parallelize([(99,)], 1))
        df = rdd.toDF(["x"]) if case == "inferred" else rdd.toDF("x long")
        before = seen.value
        if case == "schema_only":
            value = df.schema.fieldNames()
        elif case == "filter":
            value = df.filter("x > 1").count()
        elif case == "aggregate":
            value = df.selectExpr("sum(x) AS total").collect()[0].total
        elif case == "projection":
            value = sorted(row.y for row in df.selectExpr("x * 2 AS y").collect())
        elif case.startswith("limit"):
            value = [row.x for row in df.limit(int(case[5:])).collect()]
        elif case in ["collect", "inferred"]:
            value = sorted(row.x for row in df.collect())
        elif case == "repeat":
            value = [df.count(), seen.value, df.count(), seen.value]
        elif case == "cached_rdd":
            value = [[row.x for row in df.limit(1).collect()], seen.value, df.count(), seen.value]
            rdd.unpersist()
        elif case in ["shuffle", "union"]:
            value = [row.x for row in df.limit(1).collect()]
        elif case == "cached_df":
            df.cache()
            assert df.schema.fieldNames() == ["x"]
            if not classic:
                assert spark.client.schema(df._plan.to_proto(spark.client)).fieldNames() == ["x"]
            assert seen.value == 0, "schema analysis must not publish accumulator updates"
            value = [df.count(), seen.value, df.count(), seen.value]
            df.unpersist()
        else:
            value = df.count()
        results[case] = {"before": before, "after": seen.value, "value": value}

    # Atomic schema object is separate from DDL field-list parsing.
    atomic = sc.accumulator(0)

    def atomic_tick(value):
        atomic.add(1)
        return value

    atomic_df = sc.parallelize(range(5), 1).map(atomic_tick).toDF(LongType())
    results["atomic"] = {"value": sorted(row.value for row in atomic_df.collect()), "seen": atomic.value}

    empty_seen = sc.accumulator(0)

    def empty_tick(value):
        empty_seen.add(1)
        return (value,)

    empty_df = sc.parallelize(range(5), 1).map(empty_tick).filter(lambda _: False).toDF(
        StructType([StructField("x", LongType(), True)])
    )
    results["empty_output"] = {"value": empty_df.count(), "seen": empty_seen.value}

    from pyspark.sql import Observation, functions as F
    observed_seen = sc.accumulator(0)
    def observed_tick(value):
        observed_seen.add(1)
        return (value,)
    observed_df = sc.parallelize(range(5), 1).map(observed_tick).toDF("x long")
    observation = Observation("user_metrics")
    rows = observed_df.observe(observation, F.count(F.lit(1)).alias("rows")).collect()
    results["ordinary_observation"] = {"rows": len(rows), "metrics": observation.get, "seen": observed_seen.value}

    multiple = sc.accumulator(0)
    def multi_tick(value):
        multiple.add(1)
        return (value,)
    multi_df = sc.parallelize(range(12), 3).map(multi_tick).toDF("x long")
    results["multiple_partitions"] = {"rows": sorted(row.x for row in multi_df.collect()), "seen": multiple.value}

    from concurrent.futures import ThreadPoolExecutor
    concurrent_seen = sc.accumulator(0)
    def concurrent_tick(value):
        concurrent_seen.add(1)
        return (value,)
    concurrent_df = sc.parallelize(range(5), 1).map(concurrent_tick).toDF("x long")
    with ThreadPoolExecutor(max_workers=2) as executor:
        counts = list(executor.map(lambda _: concurrent_df.count(), range(2)))
    results["concurrent_actions"] = {"counts": counts, "seen": concurrent_seen.value}

    import csv
    import tempfile
    write_seen = sc.accumulator(0)
    def write_tick(value):
        write_seen.add(1)
        return (value,)
    write_df = sc.parallelize(range(5), 1).map(write_tick).toDF("x long")
    destination = Path(tempfile.mkdtemp(prefix="rdd-todf-write-")) / "data"
    write_df.write.csv(str(destination))
    written = []
    for path in destination.rglob("*.csv"):
        with path.open() as source:
            written.extend(int(row[0]) for row in csv.reader(source))
    results["write_action"] = {"rows": sorted(written), "seen": write_seen.value}

    from pyspark import AccumulatorParam
    class Box:
        def __init__(self, value):
            self.value = value
    class BoxParam(AccumulatorParam):
        def zero(self, value):
            return Box(0)
        def addInPlace(self, left, right):
            return Box(left.value + right.value)
    if not classic:
        spark_rust_rdd.install(trust_server=True)
    boxed = sc.accumulator(Box(0), BoxParam())
    def boxed_tick(value):
        boxed.add(Box(1))
        return (value,)
    boxed_count = sc.parallelize(range(5), 1).map(boxed_tick).toDF("x long").count()
    results["custom_delta_explicit_trust"] = {"rows": boxed_count, "seen": boxed.value.value}

    expected = {
        "custom_delta_explicit_trust": {"rows": 5, "seen": 5},
        "write_action": {"rows": list(range(5)), "seen": 5},
        "ordinary_observation": {"rows": 5, "metrics": {"rows": 5}, "seen": 5},
        "multiple_partitions": {"rows": list(range(12)), "seen": 12},
        "concurrent_actions": {"counts": [5, 5], "seen": 10},
        "count": {"before": 0, "after": 5, "value": 5},
        "collect": {"before": 0, "after": 5, "value": list(range(5))},
        "filter": {"before": 0, "after": 5, "value": 3},
        "aggregate": {"before": 0, "after": 5, "value": 10},
        "projection": {"before": 0, "after": 5, "value": [0, 2, 4, 6, 8]},
        "limit0": {"before": 0, "after": 0, "value": []},
        "limit1": {"before": 0, "after": 0, "value": [0]},
        "limit5": {"before": 0, "after": 0, "value": list(range(5))},
        "limit20": {"before": 0, "after": 5, "value": list(range(5))},
        "inferred": {"before": 1, "after": 6, "value": list(range(5))},
        "schema_only": {"before": 0, "after": 0, "value": ["x"]},
        "repeat": {"before": 0, "after": 10, "value": [5, 5, 5, 10]},
        "cached_rdd": {"before": 0, "after": 5, "value": [[0], 5, 5, 5]},
        "shuffle": {"before": 0, "after": 5, "value": [0]},
        "union": {"before": 0, "after": 5, "value": [0]},
        "cached_df": {"before": 0, "after": 5, "value": [5, 5, 5, 5]},
        "atomic": {"value": list(range(5)), "seen": 5},
        "empty_output": {"value": 0, "seen": 5},
    }
    assert results == expected, {key: (value, expected[key]) for key, value in results.items() if value != expected[key]}
    if os.environ.get("RDD_TODF_REPORT"):
        Path(os.environ["RDD_TODF_REPORT"]).write_text(json.dumps(results, indent=2) + "\n")
    print("RDD_DATAFRAME_ACCUMULATORS_OK", "classic" if classic else "native", len(results), flush=True)
finally:
    spark.stop()
