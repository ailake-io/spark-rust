import math

from pyspark import SparkConf, SparkContext


conf = SparkConf().setMaster("local[2]").setAppName("RddStatsReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.task.maxFailures", "1")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")


def emit(label, values, partitions):
    rdd = sc.parallelize(values, partitions)
    stats = rdd.stats()
    print(
        f"STATS|{label}|count={stats.count()}|mean={stats.mean()!r}|sum={stats.sum()!r}|"
        f"min={stats.min()!r}|max={stats.max()!r}|variance={stats.variance()!r}|"
        f"stdev={stats.stdev()!r}|sampleVariance={stats.sampleVariance()!r}|"
        f"sampleStdev={stats.sampleStdev()!r}"
    )
    print(
        f"RDD_METHODS|{label}|variance={rdd.variance()!r}|stdev={rdd.stdev()!r}|"
        f"sampleVariance={rdd.sampleVariance()!r}|"
        f"sampleStdev={rdd.sampleStdev()!r}"
    )


emit("fractional_multi_partition", [0.5, 1.5, -2.5, 4.5, 8.5], 3)
emit("singleton", [42.5], 4)
emit("empty", [], 4)
emit("nan_first", [float("nan"), 1.0], 1)
emit("nan_last", [1.0, float("nan")], 1)
emit("nan_partitioned", [float("nan"), 1.0], 2)
emit("positive_infinity_first", [float("inf"), 1.0], 1)
emit("positive_infinity_last", [1.0, float("inf")], 1)
emit("mixed_infinities", [float("inf"), float("-inf")], 1)
emit("positive_infinity_first_partitioned", [float("inf"), 1.0], 2)
emit("positive_infinity_last_partitioned", [1.0, float("inf")], 2)
emit("mixed_infinities_partitioned", [float("inf"), float("-inf")], 2)

sc.stop()
