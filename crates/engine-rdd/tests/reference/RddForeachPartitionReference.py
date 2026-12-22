from pyspark import AccumulatorParam, SparkConf, SparkContext
from pyspark import TaskContext


class PartitionRecords(AccumulatorParam):
    def zero(self, value):
        return []

    def addInPlace(self, left, right):
        left.extend(right)
        return left


conf = SparkConf().setMaster("local[2]").setAppName("RddForeachPartitionReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.task.maxFailures", "1")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

source = sc.parallelize([4, 1, 4], 7)
upstream_calls = sc.accumulator(0)
partition_calls = sc.accumulator(0)
records = sc.accumulator([], PartitionRecords())


def touch(value):
    global upstream_calls
    upstream_calls += 1
    return value


def visit_partition(iterator):
    global partition_calls, records
    values = tuple(iterator)
    partition_calls += 1
    records.add([(TaskContext.get().partitionId(), values)])


mapped = source.map(touch)
print(
    f"BEFORE|partitions={mapped.getNumPartitions()}|"
    f"upstream={upstream_calls.value}|partition_calls={partition_calls.value}"
)
mapped.foreachPartition(visit_partition)
print(
    f"FOREACH_PARTITION|records={sorted(records.value)}|"
    f"upstream={upstream_calls.value}|calls={partition_calls.value}"
)
mapped.foreachPartition(visit_partition)
print(
    f"REPEAT|upstream={upstream_calls.value}|calls={partition_calls.value}"
)

empty = sc.parallelize([], 5)
empty_calls = sc.accumulator(0)
empty_partitions = sc.accumulator(0)


def visit_empty(iterator):
    global empty_calls, empty_partitions
    values = list(iterator)
    empty_partitions += 1
    if not values:
        empty_calls += 1


empty.foreachPartition(visit_empty)
print(
    f"EMPTY|partitions={empty.getNumPartitions()}|"
    f"callbacks={empty_partitions.value}|empty={empty_calls.value}"
)


def fail_partition(iterator):
    raise RuntimeError("foreachPartition marker")


try:
    sc.parallelize([1], 1).foreachPartition(fail_partition)
except Exception as error:
    print(
        f"ERROR|failed=1|marker={int('foreachPartition marker' in str(error))}|"
        f"type={type(error).__name__}"
    )
sc.stop()
