from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddLookupReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.task.maxFailures", "1")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

unpartitioned_calls = sc.accumulator(0)


def touch_unpartitioned(pair):
    global unpartitioned_calls
    unpartitioned_calls += 1
    return pair


pairs = sc.parallelize([(1, "a"), (2, "b"), (1, "c"), (3, "d"), (2, "e")], 3)
unpartitioned = pairs.map(touch_unpartitioned)
print(f"UNPARTITIONED_BEFORE|calls={unpartitioned_calls.value}")
print(
    f"UNPARTITIONED_FOUND|values={unpartitioned.lookup(2)}|"
    f"calls={unpartitioned_calls.value}"
)
print(
    f"UNPARTITIONED_MISSING|values={unpartitioned.lookup(9)}|"
    f"calls={unpartitioned_calls.value}"
)

partitioned_calls = sc.accumulator(0)


def touch_value(value):
    global partitioned_calls
    partitioned_calls += 1
    return value


partitioned = pairs.partitionBy(4, lambda key: key % 4)
value_mapped = partitioned.mapValues(touch_value)
print(f"PARTITIONED_BEFORE|calls={partitioned_calls.value}")
print(
    f"PARTITIONED_FOUND|values={value_mapped.lookup(2)}|"
    f"calls={partitioned_calls.value}|partitions={value_mapped.getNumPartitions()}"
)
print(
    f"PARTITIONED_MISSING|values={value_mapped.lookup(9)}|"
    f"calls={partitioned_calls.value}"
)

empty = sc.parallelize([], 4)
print(f"EMPTY|values={empty.lookup(1)}|partitions={empty.getNumPartitions()}")
sc.stop()
