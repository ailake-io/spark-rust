from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddCollectAsMapReference")
conf.set("spark.ui.enabled", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

source = sc.parallelize(
    [(1, "first"), (2, "b"), (1, "same_partition_last"), (1, "later_partition")],
    3,
)
calls = sc.accumulator(0)


def touch(pair):
    global calls
    calls += 1
    return pair


lazy_pairs = source.map(touch)
print(f"LAZY|before={calls.value}")
collected = lazy_pairs.collectAsMap()
print(f"COLLECT_AS_MAP|result={sorted(collected.items())}|calls={calls.value}")

empty = sc.parallelize([], 4)
print(f"EMPTY|result={sorted(empty.collectAsMap().items())}")
sc.stop()
