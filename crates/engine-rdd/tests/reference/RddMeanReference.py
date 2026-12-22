import math

from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddMeanReference")
conf.set("spark.ui.enabled", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")


def emit(label, values, partitions):
    result = sc.parallelize(values, partitions).mean()
    print(f"MEAN|{label}|nan={math.isnan(result)}|value={result}")


emit("ordinary", [-2.0, 0.0, 3.0, 10.0], 3)
emit("singleton", [42.0], 4)
emit("empty", [], 4)
empty_stats = sc.parallelize([], 4).stats()
print(
    "STATS_EMPTY|"
    f"count={empty_stats.count()}|mean={empty_stats.mean()}|sum={empty_stats.sum()}"
)
emit("nan_first", [float("nan"), 1.0], 1)
emit("nan_last", [1.0, float("nan")], 1)
emit("positive_infinity_first", [float("inf"), 1.0], 1)
emit("positive_infinity_last", [1.0, float("inf")], 1)
emit("mixed_infinities", [float("inf"), float("-inf")], 1)
sc.stop()
