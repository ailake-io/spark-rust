from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddFoldByKeyReference")
conf.set("spark.ui.enabled", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

pairs = sc.parallelize(
    [(1, 1), (2, 2), (1, 3), (1, 4), (2, 5), (3, 6)], 3
)
folded = pairs.foldByKey(10, lambda left, right: left + right)
explicit = pairs.foldByKey(10, lambda left, right: left + right, 5)
print(
    f"PARTITIONS|source={pairs.getNumPartitions()}|"
    f"default={folded.getNumPartitions()}|explicit={explicit.getNumPartitions()}"
)
print(f"FOLD|values={sorted(folded.collect())}|explicit={sorted(explicit.collect())}")

list_pairs = sc.parallelize(
    [(1, [1]), (2, [2]), (1, [3]), (1, [4]), (2, [5]), (3, [6])], 3
)
mutable = list_pairs.foldByKey([0], lambda left, right: left + right)
print(f"MUTABLE_ZERO|values={sorted((key, tuple(values)) for key, values in mutable.collect())}")

empty = sc.parallelize([], 4)
print(f"EMPTY|partitions={empty.foldByKey(10, lambda left, right: left + right).getNumPartitions()}|values={empty.foldByKey(10, lambda left, right: left + right).collect()}")

calls = sc.accumulator(0)


def touch(pair):
    global calls
    calls += 1
    return pair


lazy = pairs.map(touch).foldByKey(10, lambda left, right: left + right)
print(f"LAZY|before={calls.value}")
lazy_values = lazy.collect()
print(f"LAZY|values={sorted(lazy_values)}|calls={calls.value}")
sc.stop()
