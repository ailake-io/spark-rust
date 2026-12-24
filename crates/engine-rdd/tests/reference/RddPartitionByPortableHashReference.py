from pyspark import SparkConf, SparkContext


conf = SparkConf().setMaster("local[2]").setAppName("RddPartitionByPortableHashReference")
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
source = sc.parallelize(pairs, 3)

partitioned = source.partitionBy(4)
print(f"DEFAULT_PARTITION_BY|{partitioned.glom().collect()!r}")
print(f"DEFAULT_PARTITIONER|{partitioned.partitioner is not None}")

integer_pairs = sc.parallelize([(-2, "negative"), (1, "one"), (4, "four")], 2)
integer_partitioned = integer_pairs.partitionBy(5)
print(f"INTEGER_PARTITION_BY|{integer_partitioned.glom().collect()!r}")

optional_pairs = sc.parallelize([(None, "none"), ("Aa", "some")], 2).partitionBy(13)
print(f"OPTION_PARTITION_BY|{optional_pairs.glom().collect()!r}")

tuple_pairs = sc.parallelize(
    [(('Aa', 1), 0), (('BB', 2), 1), (('CC', 3), 2), (('Aa', 1), 3)], 3
).partitionBy(13)
print(f"TUPLE_PARTITION_BY|{tuple_pairs.glom().collect()!r}")

float_pairs = sc.parallelize(
    [(0.0, "positive_zero"), (-0.0, "negative_zero"), (1.5, "one_and_half")], 3
).partitionBy(7)
print(f"FLOAT_PARTITION_BY|{float_pairs.glom().collect()!r}")

custom = source.partitionBy(4, lambda key: (len(key) + ord(key[0])) % 4)
print(f"CUSTOM_PARTITION_BY|{custom.glom().collect()!r}")

sc.stop()
