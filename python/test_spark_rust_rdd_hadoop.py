"""Hadoop formats of the RDD API through the JVM bridge; CLASSIC_RDD=1 runs
Spark's own. Skipped when the server has no JVM bridge."""
import os
import sys
import tempfile

from pyspark.sql import SparkSession

classic = os.environ.get("CLASSIC_RDD") == "1"
if not classic:
    import spark_rust_rdd
    spark_rust_rdd.install()

spark = (SparkSession.builder.master("local[2]")
         if classic else SparkSession.builder.remote(os.environ["SPARK_REMOTE"])).getOrCreate()
sc = spark.sparkContext
out = tempfile.mkdtemp(prefix="rdd_hadoop_")

try:
    sc.parallelize([("k1", 1.5), ("k2", 2.5)], 2).saveAsSequenceFile(out + "/seq")
except Exception as error:
    if "JVM bridge" in str(error):
        print("skipped: no JVM bridge")
        sys.exit(0)
    raise

assert sorted(sc.sequenceFile(out + "/seq").collect()) == [("k1", 1.5), ("k2", 2.5)]
assert sorted(os.listdir(out + "/seq"))[-3:] == ["_SUCCESS", "part-00000", "part-00001"]

pairs = sc.parallelize([(1, "a"), (2, "b"), (3, None)], 2)
pairs.saveAsHadoopFile(out + "/txt", "org.apache.hadoop.mapred.TextOutputFormat")
assert open(out + "/txt/part-00000").read() == "1\ta\n"
lines = sc.hadoopFile(out + "/txt", "org.apache.hadoop.mapred.TextInputFormat",
                      "org.apache.hadoop.io.LongWritable", "org.apache.hadoop.io.Text").collect()
assert sorted(lines) == [(0, "1\ta"), (0, "2\tb"), (4, "3")], lines

pairs.saveAsNewAPIHadoopFile(out + "/ntxt", "org.apache.hadoop.mapreduce.lib.output.TextOutputFormat")
assert "part-r-00001" in os.listdir(out + "/ntxt")
lines = sc.newAPIHadoopFile(out + "/ntxt", "org.apache.hadoop.mapreduce.lib.input.TextInputFormat",
                            "org.apache.hadoop.io.LongWritable", "org.apache.hadoop.io.Text").collect()
assert sorted(lines) == [(0, "1\ta"), (0, "2\tb"), (4, "3")], lines

sc.parallelize([(1, {"a": 1})], 1).saveAsSequenceFile(out + "/map")
assert sc.sequenceFile(out + "/map").collect() == [(1, {"a": 1})]

# Mixed Writable classes fail as in Spark, and the failed job leaves nothing.
try:
    pairs.saveAsSequenceFile(out + "/bad")
    raise AssertionError("expected a wrong value class failure")
except Exception as error:
    assert "wrong value class" in str(error), error
assert not os.path.exists(out + "/bad") or os.listdir(out + "/bad") == []
print("ok")
