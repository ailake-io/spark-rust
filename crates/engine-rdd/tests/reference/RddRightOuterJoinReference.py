from pyspark import SparkConf, SparkContext


conf = SparkConf().setMaster("local[2]").setAppName("RddRightOuterJoinReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.ui.showConsoleProgress", "false")
conf.set("spark.task.maxFailures", "1")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")


def normalize(rows):
    return sorted(rows, key=lambda row: (row[0], str(row[1]), str(row[2])))


def partition_rows(rdd):
    tagged = rdd.mapPartitionsWithIndex(lambda index, values: [(index, list(values))]).collect()
    return [
        (index, normalize([(key, left, right) for key, (left, right) in values]))
        for index, values in sorted(tagged)
    ]


def emit(label, rdd):
    rows = rdd.collect()
    normalized = normalize([(key, left, right) for key, (left, right) in rows])
    print(f"PARTITIONER|{label}|present={rdd.partitioner is not None}")
    print(
        f"JOIN|{label}|partitions={rdd.getNumPartitions()}|"
        f"rows={normalized}|partition_rows={partition_rows(rdd)}"
    )


left = sc.parallelize([(1, "a"), (1, "b"), (2, "c"), (4, "d")], 3)
right = sc.parallelize([(1, 10), (1, 11), (3, 30), (4, 40), (4, 41)], 4)
emit("duplicates_default", left.rightOuterJoin(right))
emit("duplicates_5_partitions", left.rightOuterJoin(right, 5))
emit("duplicates_2_partitions", left.rightOuterJoin(right, 2))

empty_left = sc.parallelize([], 3)
right_sparse = sc.parallelize([(2, 20), (2, 21), (5, 50)], 4)
emit("empty_left_4_partitions", empty_left.rightOuterJoin(right_sparse, 4))

left_sparse = sc.parallelize([(1, "left-only"), (3, "match")], 4)
empty_right = sc.parallelize([], 2)
emit("empty_right_default", left_sparse.rightOuterJoin(empty_right))
emit("empty_right_3_partitions", left_sparse.rightOuterJoin(empty_right, 3))

empty_a = sc.parallelize([], 2)
empty_b = sc.parallelize([], 4)
emit("both_empty_default", empty_a.rightOuterJoin(empty_b))
emit("both_empty_5_partitions", empty_a.rightOuterJoin(empty_b, 5))

try:
    emit("zero_partitions", left.rightOuterJoin(right, 0))
except Exception as error:
    print(f"ERROR|zero_partitions|type={type(error).__name__}|message={str(error)}")

sc.stop()
