from pyspark import SparkConf, SparkContext


conf = SparkConf().setMaster("local[2]").setAppName("RddPairKeyHashReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.ui.showConsoleProgress", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

pairs = [
    ("alpha", 1),
    ("beta", 2),
    ("alpha", 3),
    ("gamma", 4),
    ("beta", 5),
    ("delta", 6),
]
source = sc.parallelize(pairs, 4)
print(f"DEFAULT_PARALLELISM|{sc.defaultParallelism}")

reduced = source.reduceByKey(lambda left, right: left + right, 4)
print(f"REDUCE_BY_KEY|{reduced.glom().collect()!r}")

combined = source.combineByKey(
    lambda value: value,
    lambda total, value: total + value,
    lambda left, right: left + right,
    4,
)
print(f"COMBINE_BY_KEY|{combined.glom().collect()!r}")

aggregated = source.aggregateByKey(
    0,
    lambda total, value: total + value,
    lambda left, right: left + right,
    4,
)
print(f"AGGREGATE_BY_KEY|{aggregated.glom().collect()!r}")

custom = source.partitionBy(4, lambda key: (len(key) + ord(key[0])) % 4)
print(f"CUSTOM_PARTITION_BY|{custom.glom().collect()!r}")
custom_reduced = custom.reduceByKey(lambda left, right: left + right)
print(f"CUSTOM_THEN_REDUCE|{custom_reduced.glom().collect()!r}")

sc.stop()
