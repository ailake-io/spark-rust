from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddReduceByKeyLocallyReference")
conf.set("spark.ui.enabled", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

pairs = sc.parallelize([(1, 1), (2, 2), (1, -4), (3, 6), (2, 5), (1, 4)], 4)
reduced = pairs.reduceByKeyLocally(lambda left, right: left + right)
print(f"DUPLICATES|partitions={pairs.getNumPartitions()}|values={sorted(reduced.items())}")

empty = sc.parallelize([], 4)
empty_result = empty.reduceByKeyLocally(lambda left, right: left + right)
print(f"EMPTY|partitions={empty.getNumPartitions()}|values={sorted(empty_result.items())}")

collection_pairs = sc.parallelize(
    [(1, [1]), (2, [2]), (1, [3]), (1, [4])], 3
)
collection_result = collection_pairs.reduceByKeyLocally(
    lambda left, right: left + right
)
print(f"COLLECTION|values={sorted((key, tuple(value)) for key, value in collection_result.items())}")

calls = sc.accumulator(0)


def touch(pair):
    calls.add(1)
    return pair


lazy = sc.parallelize([(1, 1), (2, 2), (1, 3), (1, 4), (2, 5), (3, 6)], 3).map(touch)
print(f"BEFORE|calls={calls.value}")
first = lazy.reduceByKeyLocally(lambda left, right: left + right)
print(f"FIRST|values={sorted(first.items())}|calls={calls.value}")
second = lazy.reduceByKeyLocally(lambda left, right: left + right)
print(f"SECOND|values={sorted(second.items())}|calls={calls.value}")
sc.stop()
