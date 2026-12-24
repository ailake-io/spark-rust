import math
import sys

from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddSumReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.ui.showConsoleProgress", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")
print(f"PYTHON|version={sys.version.split()[0]}")


def emit(label, values, partitions):
    result = sc.parallelize(values, partitions).sum()
    print(f"SUM|{label}|nan={math.isnan(result)}|value={result}")


def emit_integer(label, values, partitions):
    result = sc.parallelize(values, partitions).sum()
    print(f"SUM_INT|{label}|type={type(result).__name__}|value={result}")


emit("ordinary", [1.5, -2.0, 4.25, 8.0], 3)
emit("singleton", [42.5], 4)
emit("empty", [], 4)
emit("finite_overflow", [1e308, 1e308, -1e308], 1)
emit_integer("ordinary", [1, -2, 4, 8], 3)
emit_integer("large_python_int", [2**80, 1], 1)
for partitions in (1, 2, 3):
    sequence = [1e16, 1.0, -1e16]
    rdd = sc.parallelize(sequence, partitions)
    layout = rdd.mapPartitionsWithIndex(
        lambda index, rows: [(index, list(rows))]
    ).collect()
    partials = rdd.mapPartitions(lambda rows: [sum(rows)]).collect()
    print(f"ROUNDING|partitions={partitions}|layout={layout}|partials={partials}|sum={rdd.sum()}")
emit("nan_first", [float("nan"), 1.0], 1)
emit("nan_last", [1.0, float("nan")], 1)
emit("positive_infinity", [float("inf"), 1.0], 1)
emit("mixed_infinities", [float("inf"), float("-inf")], 1)

sc.stop()
