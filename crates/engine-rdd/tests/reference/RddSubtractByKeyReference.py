import sys

from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddSubtractByKeyReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.ui.showConsoleProgress", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")
print(f"PYTHON|version={sys.version.split()[0]}")
print(f"SPARK|default_parallelism={sc.defaultParallelism}")


def layout(rdd):
    return rdd.mapPartitionsWithIndex(
        lambda partition, values: [(partition, list(values))]
    ).collect()


def emit(label, rdd):
    try:
        first = rdd.collect()
        second = rdd.collect()
        print(
            f"RDD|{label}|partitions={rdd.getNumPartitions()}|"
            f"layout={layout(rdd)!r}|rows={first!r}|repeat_equal={first == second}"
        )
    except Exception as error:
        print(
            f"RDD_ERROR|{label}|type={type(error).__name__}|"
            f"message={str(error).splitlines()[0]}"
        )


left = sc.parallelize(
    [(1, "a1"), (1, "a2"), (2, "b1"), (3, "c1"), (3, "c2"), (4, "d1"), (5, "e1")],
    3,
)
right = sc.parallelize([(2, "remove"), (2, "duplicate"), (9, "extra")], 2)
print(f"INPUT|nonempty|left={layout(left)!r}|right={layout(right)!r}")
emit("default", left.subtractByKey(right))
for partitions in (2, 5):
    emit(f"explicit_{partitions}", left.subtractByKey(right, partitions))

left_sparse = sc.parallelize([(1, "first"), (1, "second"), (2, "third")], 2)
right_empty = sc.parallelize([], 4)
print(
    f"INPUT|empty_right|left={layout(left_sparse)!r}|right={layout(right_empty)!r}"
)
emit("empty_right_default", left_sparse.subtractByKey(right_empty))
for partitions in (2, 5):
    emit(
        f"empty_right_explicit_{partitions}",
        left_sparse.subtractByKey(right_empty, partitions),
    )

left_empty = sc.parallelize([], 2)
right_nonempty = sc.parallelize([(1, "remove"), (2, "remove")], 3)
print(
    f"INPUT|empty_left|left={layout(left_empty)!r}|"
    f"right={layout(right_nonempty)!r}"
)
emit("empty_left_default", left_empty.subtractByKey(right_nonempty))
for partitions in (2, 5):
    emit(
        f"empty_left_explicit_{partitions}",
        left_empty.subtractByKey(right_nonempty, partitions),
    )

sc.stop()
