from pyspark import SparkConf, SparkContext


conf = SparkConf().setMaster("local[2]").setAppName("RddTreeAggregateReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.task.maxFailures", "1")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")


VALUES = [1, 2, 3, 4, 5]
PARTITIONS = 7
base = sc.parallelize(VALUES, PARTITIONS)
print(f"SOURCE|partitions={base.getNumPartitions()}|layout={base.glom().collect()!r}")


def type_exception_name(rdd):
    try:
        rdd.treeReduce(lambda a, b: a + b, 2)
    except Exception as error:
        return type(error).__name__
    return "none"


for depth in (1, 2, 4):
    source_calls = sc.accumulator(0)
    sequence_calls = sc.accumulator(0)
    combine_calls = sc.accumulator(0)

    def count_partitions(partition, values):
        source_calls.add(1)
        return values

    def sequence(total, value):
        sequence_calls.add(1)
        return total + value

    def combine(left, right):
        combine_calls.add(1)
        return left + right

    source = sc.parallelize(VALUES, PARTITIONS).mapPartitionsWithIndex(count_partitions)
    result = source.treeAggregate(0, sequence, combine, depth)
    print(
        f"AGGREGATE|depth={depth}|result={result}|sourceCalls={source_calls.value}|"
        f"sequenceCalls={sequence_calls.value}|combineCalls={combine_calls.value}"
    )
    repeated = source.treeAggregate(0, sequence, combine, depth)
    print(
        f"AGGREGATE_REPEAT|depth={depth}|result={repeated}|"
        f"sourceCalls={source_calls.value}|sequenceCalls={sequence_calls.value}|"
        f"combineCalls={combine_calls.value}"
    )

    ordered = sc.parallelize(["a", "b", "c", "d", "e"], PARTITIONS)
    aggregate_order = ordered.treeAggregate("", lambda a, v: a + v, lambda a, b: a + b, depth)
    reduce_order = ordered.treeReduce(lambda a, b: a + b, depth)
    print(
        f"ORDER|depth={depth}|treeAggregate={aggregate_order!r}|treeReduce={reduce_order!r}"
    )

    reduced = sc.parallelize(VALUES, PARTITIONS).treeReduce(lambda a, b: a + b, depth)
    print(f"REDUCE|depth={depth}|result={reduced}")


empty = sc.parallelize([], 4)
empty_aggregate = empty.treeAggregate(37, lambda a, v: a + v, lambda a, b: a + b, 2)
print(f"EMPTY_AGGREGATE|partitions={empty.getNumPartitions()}|result={empty_aggregate}")
try:
    empty.treeReduce(lambda a, b: a + b, 2)
except Exception as error:
    print(f"EMPTY_REDUCE|errorType={type(error).__name__}|message={str(error)!r}")

for method in ("treeAggregate", "treeReduce"):
    try:
        if method == "treeAggregate":
            base.treeAggregate(0, lambda a, v: a + v, lambda a, b: a + b, 0)
        else:
            base.treeReduce(lambda a, b: a + b, 0)
    except Exception as error:
        print(f"INVALID_DEPTH|method={method}|errorType={type(error).__name__}|message={str(error)!r}")

zero_partitions = sc.emptyRDD()
zero_aggregate = zero_partitions.treeAggregate(37, lambda a, v: a + v, lambda a, b: a + b, 2)
print(
    f"ZERO_PARTITIONS|input={zero_partitions.getNumPartitions()}|"
    f"aggregate={zero_aggregate}|"
    f"reduceError={type_exception_name(zero_partitions)}"
)


sc.stop()
