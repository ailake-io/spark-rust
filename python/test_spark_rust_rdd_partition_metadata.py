"""Focused Spark Connect test for RDD partition metadata without hidden jobs."""
import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import spark_rust_rdd

spark_rust_rdd.install()
from pyspark.sql import SparkSession

spark = SparkSession.builder.remote(
    os.environ.get("SPARK_REMOTE", "sc://127.0.0.1:16071")
).getOrCreate()

try:
    sc = spark.sparkContext

    assert sc.parallelize(range(6)).getNumPartitions() == sc.defaultParallelism
    assert sc.parallelize(range(6), 3).getNumPartitions() == 3
    assert sc.parallelize([], 4).getNumPartitions() == 4
    empty = sc.emptyRDD()
    assert empty.getNumPartitions() == 0
    empty_callbacks = sc.accumulator(0)
    assert empty.mapPartitionsWithIndex(
        lambda partition_id, values: (empty_callbacks.add(1), [])[1]
    ).collect() == []
    assert empty_callbacks.value == 0
    assert empty.union(sc.parallelize([1], 2)).getNumPartitions() == 2
    assert empty.coalesce(3).getNumPartitions() == 0
    assert empty.coalesce(3, shuffle=True).getNumPartitions() == 3
    assert sc.range(6).getNumPartitions() == sc.defaultParallelism
    assert sc.range(6, numSlices=5).getNumPartitions() == 5

    source = spark.range(6).select("id").filter("id >= 0").rdd
    assert source.getNumPartitions() == os.cpu_count()  # Spark: range uses defaultParallelism

    path = os.path.join(tempfile.mkdtemp(prefix="rdd-partition-metadata-"), "input.txt")
    with open(path, "w") as output:
        output.write("a\nb\n")

    calls = sc.accumulator(0)

    def track(value):
        calls.add(1)
        return value

    opaque = sc.textFile(path).map(track)
    opaque_partition_count = opaque.getNumPartitions()
    assert opaque_partition_count > 0
    assert calls.value == 0, "getNumPartitions unexpectedly executed the source"

    udf_calls = sc.accumulator(0)

    def map_in_pandas(batches):
        udf_calls.add(1)
        yield from batches

    transformed = spark.read.text(path).mapInPandas(
        map_in_pandas, schema="value string"
    ).rdd
    try:
        transformed.getNumPartitions()
    except NotImplementedError:
        pass
    else:
        raise AssertionError("unknown Python callback plan must not run to count partitions")
    assert udf_calls.value == 0, "partition analysis executed a Python callback"

    indexed = opaque.zipWithIndex()
    assert sorted(index for _, index in indexed.collect()) == [0, 1]
    assert indexed.getNumPartitions() > 0

    for create_rdd in (
        lambda: sc.parallelize([1], 0),
        lambda: sc.range(2, numSlices=0),
    ):
        try:
            create_rdd()
        except ValueError:
            pass
        else:
            raise AssertionError("numSlices <= 0 must be rejected")

    print("RDD PARTITION METADATA OK", flush=True)
finally:
    spark.stop()
