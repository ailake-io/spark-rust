from pyspark import SparkConf, SparkContext


conf = SparkConf().setMaster("local[2]").setAppName("RddRangeSortReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.task.maxFailures", "1")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

DATA = [
    (5, "five-a"),
    (1, "one-a"),
    (3, "three-a"),
    (2, "two-a"),
    (5, "five-b"),
    (1, "one-b"),
    (4, "four-a"),
    (3, "three-b"),
    (8, "eight-a"),
    (2, "two-b"),
    (6, "six-a"),
    (5, "five-c"),
]


def emit(label, source, result):
    partition_values = result.glom().collect()
    partition_keys = [[key for key, _ in partition] for partition in partition_values]
    print(
        f"SORT|{label}|inputPartitions={source.getNumPartitions()}|"
        f"outputPartitions={result.getNumPartitions()}|keys={partition_keys!r}|"
        f"values={partition_values!r}"
    )


def data_source(partitions):
    return sc.parallelize(DATA, partitions)


def emit_sampled(label, source, result):
    source_partitions = source.glom().collect()
    key_partitions = [
        [key for key, _ in partition] for partition in result.glom().collect()
    ]
    bounds = [
        (partition[0], partition[-1]) if partition else None
        for partition in key_partitions
    ]
    print(
        f"SAMPLED|{label}|inputPartitions={source.getNumPartitions()}|"
        f"outputPartitions={result.getNumPartitions()}|sizes={[len(p) for p in key_partitions]!r}|"
        f"ranges={bounds!r}|keys={key_partitions!r}"
    )
    fraction = min(4 * 20 / max(source.count(), 1), 1.0)
    sampled_partitions = source.sample(False, fraction, 1).glom().collect()
    print(
        f"SAMPLE_SEED1|{label}|fraction={fraction!r}|"
        f"inputKeys={[[key for key, _ in p] for p in source_partitions]!r}|"
        f"sampledKeys={[[key for key, _ in p] for p in sampled_partitions]!r}"
    )


for ascending in (True, False):
    source = data_source(3)
    emit(
        f"sortByKey_explicit4_ascending{ascending}",
        source,
        source.sortByKey(ascending=ascending, numPartitions=4),
    )

for ascending in (True, False):
    source = data_source(3)
    emit(
        f"sortBy_explicit4_ascending{ascending}",
        source,
        source.sortBy(lambda row: row[0], ascending=ascending, numPartitions=4),
    )

source = data_source(3)
emit("sortByKey_default_partitions", source, source.sortByKey())
source = data_source(3)
emit("sortBy_default_partitions", source, source.sortBy(lambda row: row[0]))

SPARSE = [(7, "seven-a"), (2, "two-a")]
for ascending in (True, False):
    source = sc.parallelize(SPARSE, 5)
    emit(
        f"sparse_explicit4_ascending{ascending}",
        source,
        source.sortByKey(ascending=ascending, numPartitions=4),
    )

empty = sc.parallelize([], 3)
emit("empty_sortByKey_explicit4", empty, empty.sortByKey(numPartitions=4))
empty = sc.parallelize([], 3)
emit("empty_sortByKey_explicit1", empty, empty.sortByKey(numPartitions=1))
empty = sc.parallelize([], 3)
emit("empty_sortBy_explicit4", empty, empty.sortBy(lambda row: row[0], numPartitions=4))

SAMPLED = [(key, f"row-{key}") for key in range(101)]
for ascending in (True, False):
    source = sc.parallelize(SAMPLED, 5)
    emit_sampled(
        f"sortByKey_sampled_ascending{ascending}",
        source,
        source.sortByKey(ascending=ascending, numPartitions=4),
    )

for ascending in (True, False):
    source = sc.parallelize(SAMPLED, 5)
    emit_sampled(
        f"sortBy_sampled_ascending{ascending}",
        source,
        source.sortBy(lambda row: row[0], ascending=ascending, numPartitions=4),
    )


def emit_sort_callbacks(label, source_calls, key_calls, sorted_rdd, repeat=True):
    build = (source_calls.value, key_calls.value)
    sorted_rdd.collect()
    first = (source_calls.value, key_calls.value)
    if repeat:
        sorted_rdd.collect()
        repeated = (source_calls.value, key_calls.value)
    else:
        repeated = None
    print(
        f"CALLS|{label}|build={build!r}|first={first!r}|"
        f"repeat={repeated!r}"
    )


for partitions in (4, 1):
    source_calls = sc.accumulator(0)
    key_calls = sc.accumulator(0)

    def counted_pair(value):
        source_calls.add(1)
        return (value, value)

    def counted_sort_by_key(key):
        key_calls.add(1)
        return key

    source = sc.parallelize(range(12), 3).map(counted_pair)
    emit_sort_callbacks(
        f"sortByKey_partitions{partitions}",
        source_calls,
        key_calls,
        source.sortByKey(numPartitions=partitions, keyfunc=counted_sort_by_key),
        repeat=(partitions > 1),
    )

for partitions in (4, 1):
    source_calls = sc.accumulator(0)
    key_calls = sc.accumulator(0)

    def counted_source(value):
        source_calls.add(1)
        return value

    def counted_sort_by(value):
        key_calls.add(1)
        return value

    source = sc.parallelize(range(12), 3).map(counted_source)
    emit_sort_callbacks(
        f"sortBy_partitions{partitions}",
        source_calls,
        key_calls,
        source.sortBy(counted_sort_by, numPartitions=partitions),
        repeat=(partitions > 1),
    )

sc.stop()
