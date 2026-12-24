from pyspark import SparkConf, SparkContext


conf = SparkConf().setMaster("local[2]").setAppName("RddDebugStringReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.task.maxFailures", "1")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")


calls = sc.accumulator(0)


def counted_increment(value):
    calls.add(1)
    return value + 1


def current_name(rdd):
    name = rdd.name
    return name() if callable(name) else name


source = sc.parallelize([1, 2, 3], 2)
source.setName("source-rdd")
print(
    f"SOURCE|type={type(source.toDebugString()).__name__}|name={current_name(source)!r}|"
    f"id={source.id()}|debug={source.toDebugString()!r}"
)

child = source.map(counted_increment).filter(lambda value: value > 2)
child.setName("filtered-rdd")
debug = child.toDebugString()
print(
    f"CHILD|type={type(debug).__name__}|name={current_name(child)!r}|id={child.id()}|"
    f"has_child_name={'filtered-rdd' in debug.decode()}|"
    f"has_parent_name={'source-rdd' in debug.decode()}|debug={debug!r}|"
    f"calls_before_action={calls.value}"
)
print(f"ACTION|count={child.count()}|calls_after_action={calls.value}")

empty = sc.parallelize([], 4).setName("empty-rdd")
empty_debug = empty.toDebugString()
print(
    f"EMPTY|type={type(empty_debug).__name__}|name={current_name(empty)!r}|"
    f"partitions={empty.getNumPartitions()}|debug={empty_debug!r}"
)

sc.stop()
