from pyspark import SparkConf, SparkContext


conf = SparkConf().setMaster("local[2]").setAppName("RddPairJoinSubtractHashReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.ui.showConsoleProgress", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")


def normalize_partition(values):
    return sorted(values, key=repr)


def layout(rdd):
    return [normalize_partition(values) for values in rdd.glom().collect()]


left = sc.parallelize(
    [("alpha", 1), ("beta", 2), ("alpha", 3), ("delta", 4)], 3
)
right = sc.parallelize(
    [("alpha", "x"), ("gamma", "y"), ("beta", "z"), ("alpha", "w")], 2
)
third = sc.parallelize([("alpha", "extra"), ("epsilon", "q")], 3)

for name, result in [
    (
        "COGROUP_DEFAULT",
        left.cogroup(right).mapValues(lambda values: (list(values[0]), list(values[1]))),
    ),
    ("JOIN_DEFAULT", left.join(right)),
    ("LEFT_OUTER_DEFAULT", left.leftOuterJoin(right)),
    ("RIGHT_OUTER_DEFAULT", left.rightOuterJoin(right)),
    ("FULL_OUTER_DEFAULT", left.fullOuterJoin(right)),
    ("LEFT_OUTER_4", left.leftOuterJoin(right, 4)),
    ("RIGHT_OUTER_4", left.rightOuterJoin(right, 4)),
    ("FULL_OUTER_4", left.fullOuterJoin(right, 4)),
    (
        "GROUP_WITH_MANY",
        left.groupWith(right, third).mapValues(lambda values: tuple(list(value) for value in values)),
    ),
    ("SUBTRACT_DEFAULT", left.subtractByKey(right)),
    ("SUBTRACT_EXPLICIT_4", left.subtractByKey(right, 4)),
]:
    print(f"{name}|PARTITIONS={result.getNumPartitions()}|LAYOUT={layout(result)!r}")

negative_left = sc.parallelize([(-1, "minus"), (1, "plus")], 2)
empty_right = sc.parallelize([], 2)
print(f"NEGATIVE_SUBTRACT_4|LAYOUT={layout(negative_left.subtractByKey(empty_right, 4))!r}")

sc.stop()
