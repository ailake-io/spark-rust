from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddGlomReference")
conf.set("spark.ui.enabled", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

source = sc.parallelize([5, 1, 5], 5)
calls = sc.accumulator(0)


def touch(value):
    global calls
    calls += 1
    return value


glommed = source.map(touch).glom()
print(f"BEFORE|partitions={glommed.getNumPartitions()}|calls={calls.value}")
print(f"GLOM|parts={glommed.collect()}|calls={calls.value}")
print(f"REPEAT|parts={glommed.collect()}|calls={calls.value}")

empty = sc.parallelize([], 4).glom()
print(f"EMPTY|partitions={empty.getNumPartitions()}|parts={empty.collect()}")
sc.stop()
