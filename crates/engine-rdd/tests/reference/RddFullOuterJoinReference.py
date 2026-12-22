from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddFullOuterJoinReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.task.maxFailures", "1")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

left = sc.parallelize([(1, "a"), (1, "b"), (2, "c"), (4, "d")], 3)
right = sc.parallelize([(1, 10), (1, 11), (3, 30), (4, 40), (4, 41)], 4)
default_join = left.fullOuterJoin(right)
explicit_join = left.fullOuterJoin(right, 5)
print(
    f"PARTITIONS|left={left.getNumPartitions()}|right={right.getNumPartitions()}|"
    f"default={default_join.getNumPartitions()}|explicit={explicit_join.getNumPartitions()}"
)
rows = explicit_join.collect()
normalized = [(key, left_value, right_value) for key, (left_value, right_value) in rows]
normalized.sort(key=lambda row: (row[0], str(row[1]), str(row[2])))
partition_rows = explicit_join.mapPartitionsWithIndex(
    lambda partition, values: [(partition, list(values))]
).collect()
partition_rows = [
    (
        partition,
        sorted(
            [(key, left_value, right_value) for key, (left_value, right_value) in values],
            key=lambda row: (row[0], str(row[1]), str(row[2])),
        ),
    )
    for partition, values in sorted(partition_rows)
]
print(f"PARTITION_ROWS|values={partition_rows}")
print(f"FULL_OUTER_JOIN|rows={normalized}")

left_calls = sc.accumulator(0)
right_calls = sc.accumulator(0)


def touch_left(pair):
    global left_calls
    left_calls += 1
    return pair


def touch_right(pair):
    global right_calls
    right_calls += 1
    return pair


marked_left = left.map(touch_left)
marked_right = right.map(touch_right)
measured = marked_left.fullOuterJoin(marked_right, 5)
print(f"LAZY|left={left_calls.value}|right={right_calls.value}")
print(f"CALLS|rows={len(measured.collect())}|left={left_calls.value}|right={right_calls.value}")
print(f"REPEAT|rows={measured.count()}|left={left_calls.value}|right={right_calls.value}")

empty_left = sc.parallelize([], 1)
empty_right = sc.parallelize([], 1)
print(
    f"EMPTY|default={empty_left.fullOuterJoin(empty_right).getNumPartitions()}|"
    f"explicit={empty_left.fullOuterJoin(empty_right, 3).getNumPartitions()}|"
    f"rows={empty_left.fullOuterJoin(empty_right, 3).collect()}"
)

try:
    zero_join = left.fullOuterJoin(right, 0)
    print(f"ZERO_PARTITIONS|output={zero_join.getNumPartitions()}|rows={len(zero_join.collect())}")
except Exception as error:
    print(f"ERROR|zero_partitions=1|type={type(error).__name__}")
sc.stop()
