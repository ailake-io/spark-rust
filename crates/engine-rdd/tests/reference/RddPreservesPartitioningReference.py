import inspect

from pyspark import SparkConf, SparkContext
from pyspark.core.rdd import RDD

conf = SparkConf().setMaster("local[2]").setAppName("RddPreservesPartitioningReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.ui.showConsoleProgress", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

for name in ("map", "flatMap", "mapPartitions", "mapPartitionsWithIndex"):
    print(f"SIGNATURE|{name}|{inspect.signature(getattr(RDD, name))}")

rows = [(key, f"v{key}") for key in range(1, 7)]


def source():
    result = sc.parallelize(rows, 3).partitionBy(3)
    layout = result.mapPartitionsWithIndex(lambda index, items: [(index, list(items))]).collect()
    print(f"SOURCE|partitioner={result.partitioner is not None}|layout={layout}")
    return result


def run(label, apply):
    for preserves in (False, True):
        accumulator = sc.accumulator(0)
        result = apply(source(), accumulator, preserves)
        before = accumulator.value
        values = result.lookup(2)
        print(
            f"RESULT|{label}|preserves={preserves}|"
            f"partitioner={result.partitioner is not None}|"
            f"numPartitions={result.getNumPartitions()}|before={before}|"
            f"lookup={values}|callbacks={accumulator.value}"
        )


def apply_map(rdd, accumulator, preserves):
    def convert(pair):
        accumulator.add(1)
        return pair

    return rdd.map(convert, preservesPartitioning=preserves)


def apply_flat_map(rdd, accumulator, preserves):
    def convert(pair):
        accumulator.add(1)
        return [pair]

    return rdd.flatMap(convert, preservesPartitioning=preserves)


def apply_map_partitions(rdd, accumulator, preserves):
    def convert(items):
        rows = list(items)
        accumulator.add(len(rows))
        return iter(rows)

    return rdd.mapPartitions(convert, preservesPartitioning=preserves)


def apply_map_partitions_with_index(rdd, accumulator, preserves):
    def convert(index, items):
        rows = list(items)
        accumulator.add(len(rows))
        return iter(rows)

    return rdd.mapPartitionsWithIndex(convert, preservesPartitioning=preserves)


run("map", apply_map)
run("flatMap", apply_flat_map)
run("mapPartitions", apply_map_partitions)
run("mapPartitionsWithIndex", apply_map_partitions_with_index)

sc.stop()
