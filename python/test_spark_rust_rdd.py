"""End-to-end check of spark_rust_rdd against a running Spark Connect server:
SPARK_REMOTE=sc://host:port python python/test_spark_rust_rdd.py"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import spark_rust_rdd; spark_rust_rdd.install()
from pyspark.sql import SparkSession
spark = SparkSession.builder.remote(os.environ.get("SPARK_REMOTE", "sc://127.0.0.1:15002")).getOrCreate()
sc = spark.sparkContext
import tempfile
WORDS = os.path.join(tempfile.mkdtemp(), "words.txt")
open(WORDS, "w").write("a b\nb c\n")
r = sc.parallelize(range(10), 3)
assert r.getNumPartitions() == 3
assert r.map(lambda x: x).getNumPartitions() == 3
assert r.filter(lambda x: x % 2 == 0).getNumPartitions() == 3
assert r.repartition(4).getNumPartitions() == 4
assert r.coalesce(2).getNumPartitions() == 2
assert r.coalesce(4, shuffle=True).getNumPartitions() == 4
known_partitions = spark.range(4).select("id").rdd
known_count = known_partitions.getNumPartitions()
assert known_count == os.cpu_count(), known_count  # local[*]: range() uses the cores
assert sorted(known_partitions.mapPartitionsWithIndex(lambda i, _: [i]).collect()) == list(range(known_count))
known_zip = known_partitions.zipWithIndex()
assert known_zip.getNumPartitions() == known_count
assert sorted(index for _, index in known_zip.collect()) == list(range(4))
assert sc.parallelize(range(6)).getNumPartitions() == sc.defaultParallelism
assert sc.range(6).getNumPartitions() == sc.defaultParallelism
for create_rdd in (lambda: sc.parallelize([1], 0), lambda: sc.range(2, numSlices=0)):
    try:
        create_rdd()
    except ValueError:
        pass
    else:
        raise AssertionError("numSlices <= 0 must be rejected")
indexed_partitions = r.mapPartitionsWithIndex(lambda i, it: [(i, list(it))]).collect()
assert sorted(i for i, _ in indexed_partitions) == [0, 1, 2], indexed_partitions
expected_indices = {}
offset = 0
for partition_id, values in sorted(indexed_partitions):
    for local_index, value in enumerate(values):
        expected_indices[value] = offset + local_index
    offset += len(values)
assert dict(r.zipWithIndex().collect()) == expected_indices
assert sorted(index for _, index in r.filter(lambda x: x % 2 == 0).zipWithIndex().collect()) == list(range(5))
assert sc.parallelize([], 3).zipWithIndex().collect() == []
assert sc.parallelize(range(4), 1).zipWithIndex().collect() == [(0, 0), (1, 1), (2, 2), (3, 3)]
assert r.map(lambda x: x*x).filter(lambda x: x % 2).collect() == [1, 9, 25, 49, 81] or sorted(r.map(lambda x: x*x).filter(lambda x: x % 2).collect()) == [1, 9, 25, 49, 81]
assert r.sum() == 45 and r.count() == 10 and r.reduce(lambda a, b: a + b) == 45 and r.max() == 9 and r.mean() == 4.5
assert r.take(3) == [0, 1, 2] or len(r.take(3)) == 3
wc = dict(sc.textFile(WORDS).flatMap(str.split).map(lambda w: (w, 1)).reduceByKey(lambda a, b: a + b).collect())
assert wc == {"a": 1, "b": 2, "c": 1}, wc
a = sc.parallelize([(1, "x"), (2, "y")]); b = sc.parallelize([(1, "p"), (3, "q")])
assert sorted(a.join(b).collect()) == [(1, ("x", "p"))]
assert sorted(a.leftOuterJoin(b).collect()) == [(1, ("x", "p")), (2, ("y", None))]
assert sorted(a.fullOuterJoin(b).collect()) == [(1, ("x", "p")), (2, ("y", None)), (3, (None, "q"))]
assert sorted(sc.parallelize([1, 1, 2]).distinct().collect()) == [1, 2]
assert sorted((k, sorted(v)) for k, v in a.union(b).groupByKey().collect()) == [(1, ["p", "x"]), (2, ["y"]), (3, ["q"])]
assert sc.parallelize([3, 1, 2]).sortBy(lambda x: x).collect() == [1, 2, 3]
assert sc.parallelize([5, 1, 4]).top(2) == [5, 4]
k = sc.broadcast(10); assert sorted(r.map(lambda x: x + k.value).collect())[0] == 10
df = sc.parallelize([(1, "a"), (2, "b")]).toDF(["id", "s"]); assert sorted(df.collect()) == sorted(spark.createDataFrame([(1, "a"), (2, "b")], ["id", "s"]).collect())
assert sorted(x.id for x in spark.range(3).rdd.collect()) == [0, 1, 2]
assert spark.range(4).rdd.map(lambda row: row.id * 2).sum() == 12
assert sorted(sc.parallelize([1, 2]).cartesian(sc.parallelize(["a"])).collect()) == [(1, "a"), (2, "a")]
assert dict(sc.parallelize(["a", "b", "a"]).countByValue()) == {"a": 2, "b": 1}
acc = sc.accumulator(0); r.foreach(lambda x: acc.add(x)); assert acc.value == 45, acc.value
from pyspark import StorageLevel
import os
cached_rdd = sc.parallelize([0], 1).map(lambda _: os.urandom(16)).cache()
assert cached_rdd.getStorageLevel() == StorageLevel.MEMORY_ONLY, cached_rdd.getStorageLevel()
cached_once = cached_rdd.collect()
assert cached_rdd.collect() == cached_once, "cache should reuse materialized RDD results"
assert cached_rdd.unpersist() is cached_rdd
assert cached_rdd.getStorageLevel() == StorageLevel.NONE, cached_rdd.getStorageLevel()
for level in [StorageLevel.MEMORY_AND_DISK, StorageLevel.DISK_ONLY]:
    cached_rdd.persist(level)
    assert cached_rdd.getStorageLevel() == level
    once = cached_rdd.collect()
    assert cached_rdd.collect() == once
    cached_rdd.unpersist()
# Spark local mode accepts replicated/off-heap levels and keeps one local copy.
for level in [StorageLevel.OFF_HEAP, StorageLevel.MEMORY_ONLY_2]:
    replicated = sc.parallelize([0], 1).map(lambda _: os.urandom(16)).persist(level)
    assert replicated.getStorageLevel() == level
    assert replicated.collect() == replicated.collect()
    replicated.unpersist()
persisted_rdd = sc.parallelize([0], 1).map(lambda _: os.urandom(16)).persist(StorageLevel.MEMORY_ONLY)
assert persisted_rdd.getStorageLevel() == StorageLevel.MEMORY_ONLY
assert persisted_rdd.collect() == persisted_rdd.collect(), "persist should reuse materialized RDD results"
persisted_rdd.unpersist()
seen = sc.accumulator(0)
def tick(x):
    seen.add(1); return (x % 3, x)
assert sorted(r.map(tick).reduceByKey(lambda a, b: a + b).collect()) == [(0, 18), (1, 12), (2, 15)]
assert seen.value == 10, seen.value
fl = sc.accumulator(0.5); r.foreach(lambda x: fl.add(1.0)); assert fl.value == 10.5
class ListParam(spark_rust_rdd.AccumulatorParam):
    def zero(self, v): return []
    def addInPlace(self, a, b): return a + (b if isinstance(b, list) else [b])
lst = sc.accumulator([], ListParam()); r.foreach(lambda x: lst.add(x)); assert sorted(lst.value) == list(range(10))
assert sc.parallelize(range(10), 1).glom().collect() == [list(range(10))]
parts = sc.parallelize([(i, i) for i in range(20)], 3).partitionBy(2, lambda k: k % 2).glom().collect()
for parity in (0, 1):
    assert sum(any(k % 2 == parity for k, _ in p) for p in parts) == 1, parts
assert sorted(sc.parallelize([("a", 1), ("b", 2)]).partitionBy(3).collect()) == [("a", 1), ("b", 2)]
import random
data = [random.randint(-1000, 1000) for _ in range(3000)]
big = sc.parallelize(data, 4)
assert big.sortBy(lambda x: x, numPartitions=4).collect() == sorted(data)
assert big.sortBy(lambda x: x, ascending=False).collect() == sorted(data, reverse=True)
assert big.map(lambda x: (x, 1)).sortByKey().keys().collect() == sorted(data)
assert sc.parallelize([], 2).sortBy(lambda x: x).collect() == [] and sc.emptyRDD().count() == 0
assert sc.emptyRDD().getNumPartitions() == 0
import datetime, decimal
from pyspark.sql import Row
values = [None, True, 3, 1.5, "s", b"\x00b", (1, "a"), [1, [2]], {"k": (1,), 2: "x"}, {1, 2},
          decimal.Decimal("1.10"), datetime.date(2026, 1, 2), datetime.datetime(2026, 1, 2, 3, 4, 5),
          Row(a=1, b="x")]
assert sc.parallelize(values, 1).collect() == values, sc.parallelize(values, 1).collect()
class Point:
    def __init__(self, x): self.x = x
try:
    sc.parallelize([Point(1)]).collect()
    raise AssertionError("custom class must not reach the client without trust_server")
except AssertionError:
    raise
except Exception as error:
    assert "trust_server" in str(error), error
spark_rust_rdd.install(trust_server=True)
assert sc.parallelize([Point(7)]).collect()[0].x == 7
print("RDD OK", flush=True)
os._exit(0)
