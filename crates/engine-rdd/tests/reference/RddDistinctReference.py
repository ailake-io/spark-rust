from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddDistinctReference")
conf.set("spark.ui.enabled", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

values = [1, 2, 1, 3, 2, 4, 5]
source = sc.parallelize(values, 3)
default_distinct = source.distinct()
explicit_distinct = source.distinct(5)
print(
    f"PARTITIONS|source={source.getNumPartitions()}|"
    f"default={default_distinct.getNumPartitions()}|"
    f"explicit={explicit_distinct.getNumPartitions()}"
)
default_parts = default_distinct.mapPartitionsWithIndex(
    lambda partition_id, rows: [(partition_id, list(rows))]
).collect()
print(f"DISTINCT|parts={default_parts}|values={sorted(default_distinct.collect())}")
explicit_parts = explicit_distinct.mapPartitionsWithIndex(
    lambda partition_id, rows: [(partition_id, list(rows))]
).collect()
print(f"EXPLICIT|parts={explicit_parts}|values={sorted(explicit_distinct.collect())}")

calls = sc.accumulator(0)


def touch(value):
    global calls
    calls += 1
    return value


lazy_distinct = sc.parallelize(values, 3).map(touch).distinct()
print(f"LAZY|before={calls.value}")
lazy_values_first = lazy_distinct.collect()
after_first = calls.value
lazy_values_second = lazy_distinct.collect()
print(
    f"LAZY|first={sorted(lazy_values_first)}|second={sorted(lazy_values_second)}|"
    f"after_first={after_first}|after_second={calls.value}"
)

empty = sc.parallelize([], 4).distinct()
print(f"EMPTY|partitions={empty.getNumPartitions()}|values={empty.collect()}")
sc.stop()
