from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddForeachReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.task.maxFailures", "1")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

source = sc.parallelize([4, 1, 4], 7)
upstream_calls = sc.accumulator(0)
foreach_calls = sc.accumulator(0)
foreach_sum = sc.accumulator(0)


def touch(value):
    global upstream_calls
    upstream_calls += 1
    return value


def visit(value):
    global foreach_calls, foreach_sum
    foreach_calls += 1
    foreach_sum += value


mapped = source.map(touch)
print(
    f"BEFORE|partitions={mapped.getNumPartitions()}|"
    f"upstream={upstream_calls.value}|foreach={foreach_calls.value}"
)
mapped.foreach(visit)
print(
    f"FOREACH|upstream={upstream_calls.value}|calls={foreach_calls.value}|"
    f"sum={foreach_sum.value}"
)
mapped.foreach(visit)
print(
    f"REPEAT|upstream={upstream_calls.value}|calls={foreach_calls.value}|"
    f"sum={foreach_sum.value}"
)

empty = sc.parallelize([], 5)
empty_calls = sc.accumulator(0)


def visit_empty(value):
    global empty_calls
    empty_calls += 1


empty.foreach(visit_empty)
print(f"EMPTY|partitions={empty.getNumPartitions()}|calls={empty_calls.value}")


def fail(value):
    raise RuntimeError(f"foreach marker {value}")


try:
    sc.parallelize([1], 1).foreach(fail)
except Exception as error:
    print(
        f"ERROR|failed=1|marker={int('foreach marker' in str(error))}|"
        f"type={type(error).__name__}"
    )
sc.stop()
