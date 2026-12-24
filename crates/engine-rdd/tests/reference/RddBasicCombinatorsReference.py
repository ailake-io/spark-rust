import sys

from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddBasicCombinatorsReference")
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


zip_left = sc.parallelize(["l0", "l1", "l2", "l3", "l4", "l5"], 3)
zip_right = sc.parallelize([10, 11, 12, 13, 14, 15], 3)
zipped = zip_left.zip(zip_right)
print(f"ZIP_INPUT|equal|left={layout(zip_left)!r}|right={layout(zip_right)!r}")
emit("zip_equal", zipped)

zip_sparse_left = sc.parallelize(["e0", "e1"], 4)
zip_sparse_right = sc.parallelize([40, 41], 4)
sparse_zip = zip_sparse_left.zip(zip_sparse_right)
print(
    f"ZIP_INPUT|empty_partitions|left={layout(zip_sparse_left)!r}|"
    f"right={layout(zip_sparse_right)!r}"
)
emit("zip_empty_partitions", sparse_zip)

zip_unequal_left = sc.parallelize(["u0", "u1", "u2", "u3", "u4"], 3)
zip_unequal_right = sc.parallelize([20, 21, 22, 23, 24, 25], 3)
print(
    f"ZIP_INPUT|unequal_lengths|left={layout(zip_unequal_left)!r}|"
    f"right={layout(zip_unequal_right)!r}"
)
emit("zip_unequal_lengths", zip_unequal_left.zip(zip_unequal_right))

zip_partition_mismatch_left = sc.parallelize(["p0", "p1"], 2)
zip_partition_mismatch_right = sc.parallelize([30, 31, 32], 3)
try:
    mismatched_zip = zip_partition_mismatch_left.zip(zip_partition_mismatch_right)
    emit("zip_partition_count_mismatch", mismatched_zip)
except Exception as error:
    print(
        f"RDD_ERROR|zip_partition_count_mismatch|type={type(error).__name__}|"
        f"message={str(error).splitlines()[0]}"
    )

union_left = sc.parallelize(["a", "dup", "dup", "c"], 3)
union_right = sc.parallelize(["dup", "d", "d"], 2)
union_rdd = union_left.union(union_right)
print(f"UNION_INPUT|left={layout(union_left)!r}|right={layout(union_right)!r}")
emit("union_duplicates_and_partitions", union_rdd)

union_empty_left = sc.parallelize([], 2)
union_nonempty_right = sc.parallelize(["r0", "r1", "r2"], 2)
union_empty = union_empty_left.union(union_nonempty_right)
print(
    f"UNION_INPUT|empty_left|left={layout(union_empty_left)!r}|"
    f"right={layout(union_nonempty_right)!r}"
)
emit("union_empty_left", union_empty)

subtract_left = sc.parallelize([1, 1, 2, 2, 3, 3, 4], 3)
subtract_right = sc.parallelize([2, 9, 9], 2)
subtract_rdd = subtract_left.subtract(subtract_right)
print(
    f"SUBTRACT_INPUT|left={layout(subtract_left)!r}|"
    f"right={layout(subtract_right)!r}"
)
emit("subtract_duplicates_and_partitions", subtract_rdd)
for explicit_partitions in (2, 5):
    explicit_subtract = subtract_left.subtract(subtract_right, explicit_partitions)
    emit(f"subtract_explicit_{explicit_partitions}", explicit_subtract)

subtract_empty_left = sc.parallelize([], 2)
subtract_nonempty_right = sc.parallelize([1, 1, 2], 3)
subtract_empty = subtract_empty_left.subtract(subtract_nonempty_right)
print(
    f"SUBTRACT_INPUT|empty_left|left={layout(subtract_empty_left)!r}|"
    f"right={layout(subtract_nonempty_right)!r}"
)
emit("subtract_empty_left", subtract_empty)

subtract_empty_right = sc.parallelize([], 4)
subtract_from_values = sc.parallelize([1, 1, 2], 2).subtract(subtract_empty_right)
emit("subtract_empty_right", subtract_from_values)

sc.stop()
