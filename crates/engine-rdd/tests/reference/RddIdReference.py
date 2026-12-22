from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddIdReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.task.maxFailures", "1")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

source = sc.parallelize([1, 2, 3], 2)
calls = sc.accumulator(0)


def touch(value):
    global calls
    calls += 1
    return value


mapped = source.map(touch)
second_map = source.map(lambda value: value + 1)
flat_mapped = source.flatMap(lambda value: [value, value])
union = source.union(second_map)
cached = mapped.cache()

print(
    "IDS|source={}|source_repeat={}|mapped={}|mapped_repeat={}|second_map={}|"
    "flat_map={}|union={}|cached={}".format(
        source.id(),
        source.id(),
        mapped.id(),
        mapped.id(),
        second_map.id(),
        flat_mapped.id(),
        union.id(),
        cached.id(),
    )
)
print(f"AFTER_ID|calls={calls.value}")
print(f"ACTION|count={mapped.count()}|calls={calls.value}|id={mapped.id()}")
sc.stop()

new_conf = SparkConf().setMaster("local[2]").setAppName("RddIdReferenceSecondContext")
new_conf.set("spark.ui.enabled", "false")
second_context = SparkContext(conf=new_conf)
second_source = second_context.parallelize([9], 1)
print(f"SECOND_CONTEXT|source_id={second_source.id()}")
second_context.stop()
