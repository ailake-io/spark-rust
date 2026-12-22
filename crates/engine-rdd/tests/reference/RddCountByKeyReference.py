from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddCountByKeyReference")
conf.set("spark.ui.enabled", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

source = sc.parallelize(
    [(1, "a"), (2, "b"), (1, "c"), (1, "d"), (2, "e"), (3, "f")], 4
)
calls = sc.accumulator(0)


def touch(pair):
    global calls
    calls += 1
    return pair


lazy_pairs = source.map(touch)
print(f"LAZY|before={calls.value}")
counts = lazy_pairs.countByKey()
print(f"COUNT_BY_KEY|result={sorted(counts.items())}|calls={calls.value}")

empty = sc.parallelize([], 4)
print(f"EMPTY|result={sorted(empty.countByKey().items())}")
sc.stop()
