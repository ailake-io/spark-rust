"""Regression for transforms whose ancestor is marked for checkpoint later."""
import os
import tempfile
from pyspark.sql import SparkSession
import spark_rust_rdd

spark_rust_rdd.install()
spark = SparkSession.builder.remote(os.environ.get("SPARK_REMOTE", "sc://127.0.0.1:16071")).getOrCreate()
try:
    sc = spark.sparkContext
    sc.setCheckpointDir(tempfile.mkdtemp(prefix="spark-rdd-lineage-"))
    base = sc.parallelize([1, 2, 3], 2)
    other = sc.parallelize([4], 1)
    union = base.union(other)
    cartesian = base.cartesian(other)
    repartitioned = base.repartition(3)
    coalesced = base.coalesce(1)
    partitioned = base.map(lambda value: (value % 2, value)).partitionBy(2)
    grouped = base.map(lambda value: (value % 2, value)).reduceByKey(lambda left, right: left + right)
    ordered = base.sortBy(lambda value: value, ascending=False)
    derived = [union, cartesian, repartitioned, coalesced, partitioned, grouped, ordered]
    before = [rdd._df._plan for rdd in derived]
    base.checkpoint()
    for rdd, plan in zip(derived, before):
        assert rdd._df._plan is not plan, "descendants must rebuild after ancestor checkpoint"
    assert sorted(union.collect()) == [1, 2, 3, 4]
    assert base.isCheckpointed()
    cartesian_before = cartesian._df._plan
    other.checkpoint()
    assert cartesian._df._plan is not cartesian_before, "second parent must also invalidate the plan"
    assert sorted(cartesian.collect()) == [(1, 4), (2, 4), (3, 4)]
    assert other.isCheckpointed()
    assert sorted(repartitioned.collect()) == [1, 2, 3]
    assert repartitioned.getNumPartitions() == 3
    assert sorted(coalesced.collect()) == [1, 2, 3]
    assert coalesced.getNumPartitions() == 1
    assert sorted(partitioned.collect()) == [(0, 2), (1, 1), (1, 3)]
    assert sorted(grouped.collect()) == [(0, 2), (1, 4)]
    assert ordered.collect() == [3, 2, 1]
    print("RDD LINEAGE OK", flush=True)
finally:
    spark.stop()
