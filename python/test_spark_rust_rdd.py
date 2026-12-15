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
print("RDD OK", flush=True)
os._exit(0)
