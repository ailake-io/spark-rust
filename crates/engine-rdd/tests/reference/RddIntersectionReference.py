from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddIntersectionReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.task.maxFailures", "1")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

left_calls = sc.accumulator(0)
right_calls = sc.accumulator(0)


def touch_left(value):
    global left_calls
    left_calls += 1
    return value


def touch_right(value):
    global right_calls
    right_calls += 1
    return value


left = sc.parallelize([1, 2, 2, 3, 4, 4], 3).map(touch_left)
right = sc.parallelize([2, 2, 4, 5], 4).map(touch_right)
intersection = left.intersection(right)
print(
    f"BEFORE|left={left_calls.value}|right={right_calls.value}|"
    f"partitions={intersection.getNumPartitions()}"
)
first = intersection.collect()
print(f"FIRST|values={first}|left={left_calls.value}|right={right_calls.value}")
partition_report = intersection.mapPartitionsWithIndex(
    lambda index, values: [(index, list(values))]
).collect()
print(f"PARTITIONS|values={partition_report}")
print(
    f"REPEAT|count={intersection.count()}|left={left_calls.value}|right={right_calls.value}"
)

for label, left_values, left_partitions, right_values, right_partitions in [
    ("EMPTY_LEFT", [], 2, [1, 2], 4),
    ("EMPTY_RIGHT", [1, 2, 2], 3, [], 2),
    ("BOTH_EMPTY", [], 3, [], 4),
]:
    result = sc.parallelize(left_values, left_partitions).intersection(
        sc.parallelize(right_values, right_partitions)
    )
    print(
        f"{label}|partitions={result.getNumPartitions()}|"
        f"values={result.collect()}"
    )
sc.stop()
