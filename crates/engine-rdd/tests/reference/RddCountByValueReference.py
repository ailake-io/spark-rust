from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddCountByValueReference")
conf.set("spark.ui.enabled", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

source = sc.parallelize([1, 2, 1, 3, 2, 1, 4], 4)
calls = sc.accumulator(0)


def touch(value):
    global calls
    calls += 1
    return value


lazy_values = source.map(touch)
print(f"LAZY|before={calls.value}")
counts = lazy_values.countByValue()
print(f"COUNT_BY_VALUE|result={sorted(counts.items())}|calls={calls.value}")

empty = sc.parallelize([], 4)
print(f"EMPTY|result={sorted(empty.countByValue().items())}")
sc.stop()
