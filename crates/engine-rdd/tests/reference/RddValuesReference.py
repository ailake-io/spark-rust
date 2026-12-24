from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddValuesReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.task.maxFailures", "1")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

calls = sc.accumulator(0)


def touch_pair(pair):
    global calls
    calls += 1
    return pair


pairs = sc.parallelize([(1, "a"), (2, "b"), (1, "c"), (3, "d"), (2, "e")], 3)
values = pairs.map(touch_pair).values()
print(f"BEFORE|calls={calls.value}|partitions={values.getNumPartitions()}")
partitions = values.mapPartitionsWithIndex(
    lambda index, items: [(index, list(items))]
).collect()
print(f"PARTITIONS|values={partitions}|calls={calls.value}")
print(f"REPEAT|count={values.count()}|calls={calls.value}")

empty = sc.parallelize([], 4).values()
print(f"EMPTY|partitions={empty.getNumPartitions()}|values={empty.collect()}")

list_key_pairs = sc.parallelize([([1], 10), ([2], 20)], 2)
print(f"UNHASHABLE_KEYS|values={list_key_pairs.values().collect()}")
sc.stop()
