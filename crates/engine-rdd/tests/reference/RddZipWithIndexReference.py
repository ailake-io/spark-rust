from pyspark import SparkConf, SparkContext


conf = SparkConf().setMaster("local[2]").setAppName("RddZipWithIndexReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.task.maxFailures", "1")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")


calls = sc.accumulator(0)


def omit_middle_and_last(partition, values):
    calls.add(1)
    rows = list(values)
    if partition in (1, 3):
        return iter(())
    return iter((partition, value) for value in rows)


source = sc.parallelize(range(8), 4).mapPartitionsWithIndex(omit_middle_and_last)
indexed = source.zipWithIndex()
print(
    f"MULTI_CONSTRUCT|partitions={indexed.getNumPartitions()}|"
    f"calls={calls.value}"
)
print(
    f"MULTI_ACTION_1|values={indexed.collect()!r}|calls={calls.value}"
)
print(
    f"MULTI_ACTION_2|values={indexed.collect()!r}|calls={calls.value}"
)

single_calls = sc.accumulator(0)


def count_single_partition(partition, values):
    single_calls.add(1)
    return iter(values)


single = sc.parallelize([10, 20, 30], 1).mapPartitionsWithIndex(
    count_single_partition
)
single_indexed = single.zipWithIndex()
print(
    f"SINGLE_CONSTRUCT|partitions={single_indexed.getNumPartitions()}|"
    f"calls={single_calls.value}"
)
print(
    f"SINGLE_ACTION|values={single_indexed.collect()!r}|"
    f"calls={single_calls.value}"
)

zero_partition = sc.emptyRDD()
zero_indexed = zero_partition.zipWithIndex()
print(
    f"ZERO_PARTITIONS|input={zero_partition.getNumPartitions()}|"
    f"output={zero_indexed.getNumPartitions()}|values={zero_indexed.collect()!r}"
)

sc.stop()
