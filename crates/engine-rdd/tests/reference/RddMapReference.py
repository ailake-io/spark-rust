from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddMapReference")
conf.set("spark.ui.enabled", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")


def emit(label, rdd):
    parts = rdd.mapPartitionsWithIndex(
        lambda partition_id, values: [f"{partition_id}:{','.join(map(str, values))}"]
    ).collect()
    print(
        f"MAP|{label}|partitions={rdd.getNumPartitions()}|"
        f"{'|'.join(parts)}|{','.join(map(str, rdd.collect()))}"
    )


source = sc.parallelize([1, 2, 3, 4, 5], 3)
mapped = source.map(lambda value: value * 10)
strings = source.map(lambda value: f"v{value}")
empty = sc.parallelize([], 4).map(lambda value: value + 1)
calls = sc.accumulator(0)


def lazy_function(value):
    global calls
    calls += 1
    return value * 2


lazy_mapped = source.map(lazy_function)
print(f"LAZY|before={calls.value}")
emit("mapped", mapped)
print(
    f"MAP|strings|partitions={strings.getNumPartitions()}|"
    f"{','.join(strings.collect())}"
)
emit("empty", empty)
lazy_count = lazy_mapped.count()
print(f"LAZY|count={lazy_count}|after={calls.value}")

keyed = sc.parallelize([(1, "a"), (2, "b"), (3, "c"), (4, "d"), (5, "e")], 3)
keyed = keyed.partitionBy(4)
mapped_default = keyed.map(lambda pair: (pair[0] * 10, pair[1]))
mapped_preserving = keyed.map(
    lambda pair: (pair[0] * 10, pair[1]), preservesPartitioning=True
)
print(
    "PARTITIONER|"
    f"source={keyed.partitioner}|default={mapped_default.partitioner}|"
    f"preserving={mapped_preserving.partitioner}|"
    f"counts={keyed.getNumPartitions()},{mapped_default.getNumPartitions()},"
    f"{mapped_preserving.getNumPartitions()}"
)
sc.stop()
