from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddNameReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.task.maxFailures", "1")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")


def current_name(rdd):
    name = rdd.name
    return name() if callable(name) else name


source = sc.parallelize([1, 2, 3], 2)
print(f"UNNAMED|name={current_name(source)!r}|id={source.id()}")
same = source.setName("primary-rdd")
print(
    f"SET|same_object={same is source}|name={current_name(source)!r}|"
    f"id={source.id()}|debug={source.toDebugString()!r}"
)

cached = source.cache()
print(
    f"CACHE|same_object={cached is source}|name={current_name(cached)!r}|"
    f"id={cached.id()}"
)

calls = sc.accumulator(0)


def counted_increment(value):
    calls.add(1)
    return value + 1


child = source.map(counted_increment)
print(f"CHILD|name={current_name(child)!r}|debug={child.toDebugString()!r}")
renamed_child = child.setName("mapped-rdd")
print(
    f"RENAMED_CHILD|same_object={renamed_child is child}|"
    f"name={current_name(child)!r}|debug={child.toDebugString()!r}|"
    f"calls_before_action={calls.value}"
)
print(f"ACTION|count={child.count()}|calls_after_action={calls.value}")

empty = sc.parallelize([], 4).setName("empty-rdd")
print(f"EMPTY|name={current_name(empty)!r}|partitions={empty.getNumPartitions()}|count={empty.count()}")
sc.stop()
