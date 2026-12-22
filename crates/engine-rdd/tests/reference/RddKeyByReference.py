from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddKeyByReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.task.maxFailures", "1")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

calls = sc.accumulator(0)


def key_for(value):
    global calls
    calls += 1
    return value % 2


source = sc.parallelize([1, 2, 2, 3, 1], 3)
keyed = source.keyBy(key_for)
print(f"BEFORE|calls={calls.value}|partitions={keyed.getNumPartitions()}")
partition_report = keyed.mapPartitionsWithIndex(
    lambda index, values: [(index, list(values))]
).collect()
print(f"PARTITIONS|values={partition_report}|calls={calls.value}")
print(f"REPEAT|count={keyed.count()}|calls={calls.value}")

empty = sc.parallelize([], 4).keyBy(lambda value: value)
print(f"EMPTY|partitions={empty.getNumPartitions()}|values={empty.collect()}")

unhashable_keys = sc.parallelize([1, 2], 2).keyBy(lambda value: [value])
print(f"UNHASHABLE|values={unhashable_keys.collect()}")
sc.stop()
