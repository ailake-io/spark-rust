from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddGroupByReference")
conf.set("spark.ui.enabled", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

source = sc.parallelize([1, 2, 3, 4, 5, 6, 7], 4)
calls = sc.accumulator(0)


def touch(value):
    global calls
    calls += 1
    return value


grouped = source.map(touch).groupBy(lambda value: value % 3)
print(f"BEFORE|partitions={grouped.getNumPartitions()}|calls={calls.value}")
values = sorted((key, sorted(items)) for key, items in grouped.collect())
print(f"GROUP_BY|values={values}|calls={calls.value}")
print(f"REPEAT|count={grouped.count()}|calls={calls.value}")

explicit = source.groupBy(lambda value: value % 3, 5)
print(
    f"EXPLICIT|partitions={explicit.getNumPartitions()}|"
    f"values={sorted((key, sorted(items)) for key, items in explicit.collect())}"
)

grouped_pairs = source.map(lambda value: (value % 3, value)).groupByKey()
print(
    f"GROUP_BY_KEY|partitions={grouped_pairs.getNumPartitions()}|"
    f"values={sorted((key, sorted(items)) for key, items in grouped_pairs.collect())}"
)

custom = source.groupBy(
    lambda value: value % 3,
    2,
    lambda key: 0 if key % 2 == 0 else 1,
)
custom_partitions = custom.mapPartitionsWithIndex(
    lambda partition, rows: [(partition, list(rows))]
).collect()
normalized_custom = [
    (partition, sorted((key, sorted(items)) for key, items in rows))
    for partition, rows in sorted(custom_partitions)
]
print(f"CUSTOM|partitions={custom.getNumPartitions()}|values={normalized_custom}")

empty = sc.parallelize([], 4).groupBy(lambda value: value % 3)
print(f"EMPTY|partitions={empty.getNumPartitions()}|values={empty.collect()}")

zero = source.groupBy(lambda value: value, 0)
print(f"ZERO|partitions={zero.getNumPartitions()}|values={zero.collect()}")
zero_keyed = source.map(lambda value: (value, value)).groupByKey(0)
print(
    f"ZERO_KEYED|partitions={zero_keyed.getNumPartitions()}|"
    f"values={zero_keyed.collect()}"
)
sc.stop()
