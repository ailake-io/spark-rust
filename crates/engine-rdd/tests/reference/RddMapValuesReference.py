from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddMapValuesReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.task.maxFailures", "1")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

calls = sc.accumulator(0)


def map_value(value):
    global calls
    calls += 1
    return value.upper()


pairs = sc.parallelize([(1, "a"), (2, "b"), (1, "c"), (3, "d"), (2, "e")], 3)
mapped = pairs.mapValues(map_value)
print(f"BEFORE|calls={calls.value}|partitions={mapped.getNumPartitions()}")
partitions = mapped.mapPartitionsWithIndex(
    lambda index, values: [(index, list(values))]
).collect()
print(f"PARTITIONS|values={partitions}|calls={calls.value}")
print(f"REPEAT|count={mapped.count()}|calls={calls.value}")

partitioned_calls = sc.accumulator(0)


def touch_partitioned(value):
    global partitioned_calls
    partitioned_calls += 1
    return value


partitioned = pairs.partitionBy(4, lambda key: key % 4)
partitioned_mapped = partitioned.mapValues(touch_partitioned)
print(
    f"PARTITIONER|same={partitioned.partitioner == partitioned_mapped.partitioner}|"
    f"partitions={partitioned_mapped.getNumPartitions()}"
)
print(
    f"PARTITIONED_LOOKUP|values={partitioned_mapped.lookup(2)}|"
    f"calls={partitioned_calls.value}"
)
print(
    f"PARTITIONED_MISSING|values={partitioned_mapped.lookup(9)}|"
    f"calls={partitioned_calls.value}"
)

empty = sc.parallelize([], 4).mapValues(map_value)
print(f"EMPTY|partitions={empty.getNumPartitions()}|values={empty.collect()}")

list_key_pairs = sc.parallelize([([1], 10), ([2], 20)], 2).mapValues(lambda value: value + 1)
print(f"UNHASHABLE|values={list_key_pairs.collect()}")
sc.stop()
