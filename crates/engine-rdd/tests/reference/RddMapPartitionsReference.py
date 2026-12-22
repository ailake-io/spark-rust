from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddMapPartitionsReference")
conf.set("spark.ui.enabled", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

source = sc.parallelize([1, 2, 3, 4, 5], 3)
calls = sc.accumulator(0)


def summarize_partition(values):
    global calls
    calls += 1
    rows = list(values)
    return [sum(rows)] if rows else []


mapped = source.mapPartitions(summarize_partition)
print(f"LAZY|before={calls.value}")
parts = mapped.mapPartitionsWithIndex(
    lambda partition_id, values: [(partition_id, list(values))]
).collect()
print(
    f"MAPPARTITIONS|parts={mapped.getNumPartitions()}|rows={parts}|"
    f"calls={calls.value}"
)

empty_calls = sc.accumulator(0)


def observe_empty_partition(values):
    global empty_calls
    empty_calls += 1
    return iter(values)


empty = sc.parallelize([], 4).mapPartitions(observe_empty_partition)
empty_count = empty.count()
print(
    f"EMPTY|partitions={empty.getNumPartitions()}|count={empty_count}|"
    f"calls={empty_calls.value}"
)

keyed = sc.parallelize([(1, "a"), (2, "b"), (3, "c"), (4, "d")], 2)
keyed = keyed.partitionBy(3)
mapped_default = keyed.mapPartitions(lambda values: values)
mapped_preserving = keyed.mapPartitions(lambda values: values, preservesPartitioning=True)
print(
    "PARTITIONER|"
    f"source={keyed.partitioner}|default={mapped_default.partitioner}|"
    f"preserving={mapped_preserving.partitioner}|"
    f"counts={keyed.getNumPartitions()},{mapped_default.getNumPartitions()},"
    f"{mapped_preserving.getNumPartitions()}"
)
sc.stop()
