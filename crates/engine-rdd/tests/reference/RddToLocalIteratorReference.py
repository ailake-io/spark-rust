import sys

from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddToLocalIteratorReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.task.maxFailures", "1")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")
print(f"PYTHON|version={sys.version.split()[0]}")

calls = sc.accumulator(0)


def touch(value):
    global calls
    calls += 1
    return value


source = sc.parallelize([10, 20, 30, 40, 50], 3).map(touch)
iterator = source.toLocalIterator()
print(f"LAZY_BEFORE|calls={calls.value}")
first = next(iterator)
print(f"LAZY_FIRST|value={first}|calls={calls.value}")
rest = list(iterator)
print(f"LAZY_REST|values={rest}|calls={calls.value}")
repeat = list(source.toLocalIterator())
print(f"REPEATED|values={repeat}|calls={calls.value}")

empty_partition_calls = sc.accumulator(0)


def touch_empty_partition(index, values):
    global empty_partition_calls
    empty_partition_calls += 1
    return values


empty = sc.parallelize([], 4).mapPartitionsWithIndex(touch_empty_partition)
print(f"EMPTY_BEFORE|calls={empty_partition_calls.value}")
empty_values = list(empty.toLocalIterator())
print(f"EMPTY_AFTER|values={empty_values}|calls={empty_partition_calls.value}")

for prefetch in (False, True):
    prefetch_calls = sc.accumulator(0)

    def touch_prefetch(value):
        global prefetch_calls
        prefetch_calls += 1
        return value

    prefetched_source = sc.parallelize([1, 2, 3, 4, 5], 3).map(touch_prefetch)
    prefetched_iterator = prefetched_source.toLocalIterator(prefetchPartitions=prefetch)
    print(f"PREFETCH_BEFORE|enabled={prefetch}|calls={prefetch_calls.value}")
    values = list(prefetched_iterator)
    print(f"PREFETCH_AFTER|enabled={prefetch}|values={values}|calls={prefetch_calls.value}")

failing = sc.parallelize([1, 2, 3, 4], 2).mapPartitionsWithIndex(
    lambda index, values: (_ for _ in ()).throw(ValueError("reference partition failure"))
    if index == 1
    else values
)
try:
    list(failing.toLocalIterator())
except Exception as error:
    print(f"FAILURE|type={type(error).__name__}|message={str(error).splitlines()[0]}")

sc.stop()
