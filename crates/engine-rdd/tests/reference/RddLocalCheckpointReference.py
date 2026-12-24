import sys

from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddLocalCheckpointReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.ui.showConsoleProgress", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")
print(f"PYTHON|version={sys.version.split()[0]}")

calls = sc.accumulator(0)


def record(value):
    calls.add(1)
    return value * 10


rdd = sc.parallelize([1, 2, 3, 4], 2).map(record)
print(
    "STATE|before_mark"
    f"|calls={calls.value}|local={rdd.isLocallyCheckpointed()}"
    f"|checkpointed={rdd.isCheckpointed()}"
)
rdd.localCheckpoint()
print(
    "STATE|after_mark"
    f"|calls={calls.value}|local={rdd.isLocallyCheckpointed()}"
    f"|checkpointed={rdd.isCheckpointed()}"
)
print(f"VALUES|first={rdd.collect()}")
print(
    "STATE|after_first_action"
    f"|calls={calls.value}|local={rdd.isLocallyCheckpointed()}"
    f"|checkpointed={rdd.isCheckpointed()}"
)
print(f"VALUES|repeat={rdd.collect()}")
print(
    "STATE|after_repeat"
    f"|calls={calls.value}|local={rdd.isLocallyCheckpointed()}"
    f"|checkpointed={rdd.isCheckpointed()}"
)

partial_partition_calls = sc.accumulator(0)
partial_row_calls = sc.accumulator(0)


def record_partial_partition(partition, values):
    partial_partition_calls.add(1)
    for value in values:
        partial_row_calls.add(1)
        yield value * 10


partial = sc.parallelize([1, 2, 3, 4], 2).mapPartitionsWithIndex(record_partial_partition)
alias = partial
print(
    "PARTIAL|before_mark"
    f"|partitionCalls={partial_partition_calls.value}|rowCalls={partial_row_calls.value}"
    f"|alias_same_object={alias is partial}"
    f"|local={partial.isLocallyCheckpointed()}"
    f"|checkpointed={partial.isCheckpointed()}"
)
alias.localCheckpoint()
print(
    "PARTIAL|after_mark"
    f"|partitionCalls={partial_partition_calls.value}|rowCalls={partial_row_calls.value}"
    f"|alias_local={alias.isLocallyCheckpointed()}"
    f"|source_local={partial.isLocallyCheckpointed()}"
    f"|alias_checkpointed={alias.isCheckpointed()}"
    f"|source_checkpointed={partial.isCheckpointed()}"
)
print(
    f"PARTIAL|first_action_take={alias.take(1)}|"
    f"partitionCalls={partial_partition_calls.value}|rowCalls={partial_row_calls.value}"
)
print(
    "PARTIAL|after_first_action"
    f"|partitionCalls={partial_partition_calls.value}|rowCalls={partial_row_calls.value}"
    f"|alias_local={alias.isLocallyCheckpointed()}"
    f"|alias_checkpointed={alias.isCheckpointed()}"
    f"|source_checkpointed={partial.isCheckpointed()}"
)
print(
    f"PARTIAL|repeated_collect={partial.collect()}|"
    f"partitionCalls={partial_partition_calls.value}|rowCalls={partial_row_calls.value}"
)
print(
    "PARTIAL|after_repeat"
    f"|alias_checkpointed={alias.isCheckpointed()}"
    f"|source_checkpointed={partial.isCheckpointed()}"
    f"|partitionCalls={partial_partition_calls.value}|rowCalls={partial_row_calls.value}"
)
print(
    f"PARTIAL|repeated_collect_2={alias.collect()}|"
    f"partitionCalls={partial_partition_calls.value}|rowCalls={partial_row_calls.value}"
)

cached_partition_calls = sc.accumulator(0)
cached_row_calls = sc.accumulator(0)


def record_cached_partition(partition, values):
    cached_partition_calls.add(1)
    for value in values:
        cached_row_calls.add(1)
        yield value * 10


cached_source = sc.parallelize([1, 2, 3, 4], 2).mapPartitionsWithIndex(
    record_cached_partition
)
cached_alias = cached_source
cached_source.cache()
print(
    "CACHED|before_materialization"
    f"|partitionCalls={cached_partition_calls.value}|rowCalls={cached_row_calls.value}"
    f"|local={cached_source.isLocallyCheckpointed()}"
    f"|checkpointed={cached_source.isCheckpointed()}"
)
print(
    f"CACHED|materialized={cached_source.collect()}|"
    f"partitionCalls={cached_partition_calls.value}|rowCalls={cached_row_calls.value}"
)
cached_alias.localCheckpoint()
print(
    "CACHED|after_mark"
    f"|partitionCalls={cached_partition_calls.value}|rowCalls={cached_row_calls.value}"
    f"|alias_local={cached_alias.isLocallyCheckpointed()}"
    f"|source_local={cached_source.isLocallyCheckpointed()}"
    f"|alias_checkpointed={cached_alias.isCheckpointed()}"
    f"|source_checkpointed={cached_source.isCheckpointed()}"
)
print(
    f"CACHED|first_action={cached_alias.collect()}|"
    f"partitionCalls={cached_partition_calls.value}|rowCalls={cached_row_calls.value}"
)
print(
    "CACHED|after_first_action"
    f"|alias_checkpointed={cached_alias.isCheckpointed()}"
    f"|source_checkpointed={cached_source.isCheckpointed()}"
    f"|partitionCalls={cached_partition_calls.value}|rowCalls={cached_row_calls.value}"
)
print(
    f"CACHED|repeated_action={cached_source.collect()}|"
    f"partitionCalls={cached_partition_calls.value}|rowCalls={cached_row_calls.value}"
)

sc.stop()
