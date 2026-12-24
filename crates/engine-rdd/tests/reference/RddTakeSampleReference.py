import sys

from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddTakeSampleReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.ui.showConsoleProgress", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")


def source(values, partitions):
    # The Rust source is given equal input partitions before the same 4 -> 3
    # contiguous coalesce, so the per-partition seeded RNG sees the same rows.
    if partitions == 3 and len(values) == 8:
        return sc.parallelize(values, 4).coalesce(3)
    return sc.parallelize(values, partitions)


def emit(label, values, partitions, with_replacement, count, seed):
    sampled = source(values, partitions).takeSample(
        with_replacement, count, seed
    )
    repeated = source(values, partitions).takeSample(
        with_replacement, count, seed
    )
    print(
        f"SAMPLE|{label}|replacement={with_replacement}|count={count}|seed={seed}"
        f"|parts={partitions}|rows={sampled}|length={len(sampled)}"
        f"|distinct={len(set(sampled))}|repeat_equal={sampled == repeated}"
    )


values = list(range(8))
print(f"PARTITIONS|values={source(values, 3).glom().collect()}")
for seed in (0, 42, 2024, -7):
    emit("small-no-replacement", values, 3, False, 3, seed)
    emit("small-with-replacement", values, 3, True, 3, seed)

emit("no-replacement-equal-size", values, 3, False, 8, 42)
emit("no-replacement-larger-than-input", values, 3, False, 12, 42)
emit("with-replacement-larger-than-input", values, 3, True, 12, 42)
emit("zero-request", values, 3, False, 0, 42)
emit("single-partition", values, 1, False, 3, 42)
emit("many-empty-partitions", values[:2], 5, False, 2, 42)
emit("empty-no-replacement", [], 4, False, 3, 42)
emit("empty-with-replacement", [], 4, True, 3, 42)
emit("empty-over-int32", [], 4, True, 3_000_000_000, 42)
emit("nonempty-over-int32-no-replacement", [0, 1, 2, 3], 2, False, 3_000_000_000, 42)

for count in (-1, sys.maxsize):
    try:
        result = sc.parallelize([], 1).takeSample(True, count, 42)
    except Exception as error:
        print(
            f"INVALID|count={count}|type={type(error).__name__}"
            f"|message={str(error).splitlines()[0]}"
        )
    else:
        print(f"INVALID|count={count}|unexpected={result}")

sc.stop()
