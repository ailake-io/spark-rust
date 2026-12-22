from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddRepartitionReference")
conf.set("spark.ui.enabled", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

source = sc.parallelize(list(range(10)), 3)
legacy = sc.parallelize(list(range(8)), 2).repartition(2).glom().collect()
print(f"ROUND_ROBIN|buckets={[tuple(sorted(bucket)) for bucket in legacy]}")
for requested in (1, 2, 5, 7):
    shuffled = source.repartition(requested)
    buckets = shuffled.glom().collect()
    normalized = [tuple(sorted(bucket)) for bucket in buckets]
    print(f"LAYOUT|requested={requested}|partitions={shuffled.getNumPartitions()}|buckets={normalized}")

small = sc.parallelize([7, 8], 4)
small_shuffled = small.repartition(5).glom().collect()
print(f"SMALL|buckets={[tuple(sorted(bucket)) for bucket in small_shuffled]}")

empty = sc.parallelize([], 4).repartition(5)
print(f"EMPTY|partitions={empty.getNumPartitions()}|buckets={empty.glom().collect()}")

calls = sc.accumulator(0)


def touch(value):
    calls.add(1)
    return value


counted = sc.parallelize(list(range(6)), 3).map(touch).repartition(5)
print(f"BEFORE|calls={calls.value}")
first = counted.glom().collect()
print(f"FIRST|count={sum(map(len, first))}|calls={calls.value}")
second = counted.glom().collect()
print(f"SECOND|count={sum(map(len, second))}|calls={calls.value}")

for requested in (0, -1):
    try:
        sc.parallelize([1], 1).repartition(requested)
    except Exception as error:
        print(f"INVALID|requested={requested}|type={type(error).__name__}")
    else:
        print(f"INVALID|requested={requested}|accepted=True")

sc.stop()
