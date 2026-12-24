import tempfile

from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddCartesianAccumReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.ui.showConsoleProgress", "false")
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


left = sc.parallelize(["a", "b", "c", "d"], 2).map(touch_left)
right = sc.parallelize([1, 2, 3], 3).map(touch_right)
cartesian = left.cartesian(right)
print(f"LAZY_BEFORE|left={left_calls.value}|right={right_calls.value}")
values = cartesian.collect()
print(
    f"RESULT|partitions={cartesian.getNumPartitions()}|values={values}"
    f"|left={left_calls.value}|right={right_calls.value}"
)
repeat = cartesian.collect()
print(
    f"REPEAT|same={values == repeat}|left={left_calls.value}|right={right_calls.value}"
)


empty_left_calls = sc.accumulator(0)
empty_right_calls = sc.accumulator(0)


def touch_partition(which):
    def apply(index, values):
        global empty_left_calls, empty_right_calls
        if which == "left":
            empty_left_calls += 1
        else:
            empty_right_calls += 1
        return values

    return apply


empty_left = sc.parallelize([], 2).mapPartitionsWithIndex(touch_partition("left"))
nonempty_right = sc.parallelize([1, 2, 3], 3).mapPartitionsWithIndex(
    touch_partition("right")
)
empty_result = empty_left.cartesian(nonempty_right).collect()
print(
    f"EMPTY_LEFT|values={empty_result}|left_partitions={empty_left_calls.value}"
    f"|right_partitions={empty_right_calls.value}"
)

sc.stop()
