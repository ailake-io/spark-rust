from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddKeysReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.task.maxFailures", "1")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

calls = sc.accumulator(0)


def touch(pair):
    global calls
    calls += 1
    return pair


pairs = sc.parallelize([(1, "a"), (2, "b"), (1, "c"), (3, "d"), (2, "e")], 3).map(touch)
keys = pairs.keys()
print(f"BEFORE|calls={calls.value}|partitions={keys.getNumPartitions()}")
partition_report = keys.mapPartitionsWithIndex(
    lambda index, values: [(index, list(values))]
).collect()
print(f"PARTITIONS|values={partition_report}|calls={calls.value}")
print(f"REPEAT|count={keys.count()}|calls={calls.value}")

empty_keys = sc.parallelize([], 4).keys()
print(f"EMPTY|partitions={empty_keys.getNumPartitions()}|values={empty_keys.collect()}")

unhashable_keys = sc.parallelize([([1], 10), ([2], 20)], 2).keys()
print(f"UNHASHABLE|values={unhashable_keys.collect()}")
sc.stop()
