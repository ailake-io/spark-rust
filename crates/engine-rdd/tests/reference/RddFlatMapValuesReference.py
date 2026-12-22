from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddFlatMapValuesReference")
conf.set("spark.ui.enabled", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

pairs = sc.parallelize(
    [(1, "a"), (2, "b"), (1, "c"), (3, "d"), (3, "e")], 3
)
expanded = pairs.flatMapValues(
    lambda value: {
        "a": [1, 2],
        "b": [],
        "c": [3],
        "d": [4, 4],
        "e": [5],
    }[value]
)
parts = expanded.mapPartitionsWithIndex(
    lambda partition_id, rows: [(partition_id, list(rows))]
).collect()
print(
    f"FLAT_MAP_VALUES|partitions={expanded.getNumPartitions()}|"
    f"parts={parts}|values={expanded.collect()}"
)

calls = sc.accumulator(0)


def expand(value):
    global calls
    calls += 1
    return [value, value]


lazy = pairs.flatMapValues(expand)
print(f"LAZY|before={calls.value}")
lazy_values = lazy.count()
print(f"LAZY|count={lazy_values}|after={calls.value}")

empty_result = pairs.flatMapValues(lambda _value: [])
empty_input = sc.parallelize([], 4).flatMapValues(lambda value: [value])
print(
    f"EMPTY|nonePartitions={empty_result.getNumPartitions()}|"
    f"none={empty_result.collect()}|inputPartitions={empty_input.getNumPartitions()}|"
    f"input={empty_input.collect()}"
)

partitioned = pairs.partitionBy(4)
preserved = partitioned.flatMapValues(lambda value: [value, value])
print(
    "PARTITIONER|"
    f"source={partitioned.partitioner}|preserved={preserved.partitioner}|"
    f"counts={partitioned.getNumPartitions()},{preserved.getNumPartitions()}"
)
sc.stop()
