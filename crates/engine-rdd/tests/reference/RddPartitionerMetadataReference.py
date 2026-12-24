from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddPartitionerMetadataReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.task.maxFailures", "1")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

source = sc.parallelize(
    [(1, "a"), (2, "b"), (1, "c"), (3, "d"), (2, "e")], 3
)
partitioned = source.partitionBy(4, lambda key: key % 4)

map_calls = sc.accumulator(0)


def touch_map(value):
    global map_calls
    map_calls += 1
    return value


mapped = partitioned.mapValues(touch_map)
print(
    f"PARTITIONERS|parts={mapped.getNumPartitions()}|"
    f"mapValues={mapped.partitioner == partitioned.partitioner}"
)
print(f"MAP_FOUND|values={mapped.lookup(2)}|calls={map_calls.value}")
print(f"MAP_MISSING|values={mapped.lookup(9)}|calls={map_calls.value}")

flat_calls = sc.accumulator(0)


def touch_flat(value):
    global flat_calls
    flat_calls += 1
    return [f"{value}!", f"{value}!!"]


expanded = partitioned.flatMapValues(touch_flat)
print(
    f"FLAT_PARTITIONER|same={expanded.partitioner == partitioned.partitioner}|"
    f"found={expanded.lookup(2)}|calls={flat_calls.value}"
)
print(f"FLAT_MISSING|values={expanded.lookup(9)}|calls={flat_calls.value}")

filter_calls = sc.accumulator(0)


def touch_filter(pair):
    global filter_calls
    filter_calls += 1
    return pair[1] != "e"


filtered = partitioned.filter(touch_filter)
print(
    f"FILTER_PARTITIONER|same={filtered.partitioner == partitioned.partitioner}|"
    f"found={filtered.lookup(2)}|calls={filter_calls.value}"
)
print(f"FILTER_MISSING|values={filtered.lookup(9)}|calls={filter_calls.value}")

chain_map_calls = sc.accumulator(0)
chain_flat_calls = sc.accumulator(0)
chain_filter_calls = sc.accumulator(0)


def touch_chain_map(value):
    global chain_map_calls
    chain_map_calls += 1
    return value


def touch_chain_flat(value):
    global chain_flat_calls
    chain_flat_calls += 1
    return [value, f"{value}!"]


def touch_chain_filter(pair):
    global chain_filter_calls
    chain_filter_calls += 1
    return pair[1].endswith("!")


chain = (
    partitioned.mapValues(touch_chain_map)
    .flatMapValues(touch_chain_flat)
    .filter(touch_chain_filter)
)
print(
    "CHAIN_FOUND|"
    f"values={chain.lookup(2)}|map={chain_map_calls.value}|"
    f"flat={chain_flat_calls.value}|filter={chain_filter_calls.value}"
)
print(
    "CHAIN_MISSING|"
    f"values={chain.lookup(9)}|map={chain_map_calls.value}|"
    f"flat={chain_flat_calls.value}|filter={chain_filter_calls.value}"
)

grouped_calls = sc.accumulator(0)


def touch_grouped(values):
    global grouped_calls
    grouped_calls += 1
    return values


grouped = partitioned.groupByKey(4).mapValues(touch_grouped)
print(
    f"GROUPED_FOUND|values={[list(values) for values in grouped.lookup(2)]}|"
    f"calls={grouped_calls.value}"
)
print(
    f"GROUPED_MISSING|values={grouped.lookup(9)}|calls={grouped_calls.value}"
)

sorted_calls = sc.accumulator(0)


def touch_sorted(value):
    global sorted_calls
    sorted_calls += 1
    return value


sorted_pairs = partitioned.repartitionAndSortWithinPartitions(
    4, partitionFunc=lambda key: key % 4
).mapValues(touch_sorted)
print(
    f"SORTED_FOUND|values={sorted_pairs.lookup(2)}|calls={sorted_calls.value}"
)
print(
    f"SORTED_MISSING|values={sorted_pairs.lookup(9)}|calls={sorted_calls.value}"
)

custom_calls = sc.accumulator(0)


def touch_custom(value):
    global custom_calls
    custom_calls += 1
    return value


custom = sc.parallelize([(1, "a"), (-2, "b"), (4, "c"), (3, "d")], 2).partitionBy(
    3, lambda key: abs(key) % 3
).mapValues(touch_custom)
print(f"CUSTOM_FOUND|values={custom.lookup(-2)}|calls={custom_calls.value}")
print(f"CUSTOM_MISSING|values={custom.lookup(5)}|calls={custom_calls.value}")

sc.stop()
