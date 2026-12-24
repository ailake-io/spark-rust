import sys

from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddFloatValueOperationsReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.ui.showConsoleProgress", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")
print(f"PYTHON|version={sys.version.split()[0]}")

values = [1.25, 1.25, -0.0, 0.0, 2.5]
rdd = sc.parallelize(values, 3)
counts = rdd.countByValue()
print(f"COUNT_BY_VALUE|{sorted(counts.items())}")
distinct = rdd.distinct(3)
print(f"DISTINCT|{sorted(distinct.collect())}")
print(f"DISTINCT_PARTITIONS|{distinct.glom().collect()}")

left = sc.parallelize([-0.0, 1.25, 2.5, 2.5], 2)
right = sc.parallelize([0.0, 2.5, 9.0], 2)
intersection = left.intersection(right)
print(f"INTERSECTION|{sorted(intersection.collect())}")
print(f"INTERSECTION_PARTITIONS|{intersection.glom().collect()}")

tuple_values = sc.parallelize([(1.25, -0.0), (1.25, 0.0), (2.5, 1.0)], 2)
print(f"TUPLE_COUNTS|{sorted(tuple_values.countByValue().items())}")
print(f"TUPLE_DISTINCT|{sorted(tuple_values.distinct().collect())}")

sc.stop()
