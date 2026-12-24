import sys

from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddSampleByKeyReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.ui.showConsoleProgress", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")
print(f"PYTHON|version={sys.version.split()[0]}")

rows = (
    [("a", f"a{index}") for index in range(8)]
    + [("b", f"b{index}") for index in range(5)]
    + [("c", f"c{index}") for index in range(3)]
    + [("d", f"d{index}") for index in range(2)]
)


def layout(rdd):
    return rdd.mapPartitionsWithIndex(
        lambda partition, values: [(partition, list(values))]
    ).collect()


def sample(label, values, partitions, with_replacement, fractions, seed=2024):
    rdd = sc.parallelize(values, partitions)
    try:
        sampled = rdd.sampleByKey(with_replacement, fractions, seed)
        first = sampled.collect()
        second = sampled.collect()
        print(
            f"SAMPLE|{label}|replacement={with_replacement}|seed={seed}|"
            f"partitions={sampled.getNumPartitions()}|layout={layout(rdd)!r}|"
            f"rows={first!r}|repeat_equal={first == second}"
        )
    except Exception as error:
        print(
            f"SAMPLE_ERROR|{label}|replacement={with_replacement}|"
            f"type={type(error).__name__}|message={str(error).splitlines()[0]}"
        )


fractions = {"a": 0.5, "b": 1.0, "c": 0.4, "d": 0.0}
sample("seeded_without_replacement", rows, 1, False, fractions)
sample("seeded_with_replacement", rows, 1, True, fractions)

boundary_rows = [("zero", "z0"), ("one", "o0"), ("over", "x0"), ("over", "x1")]
boundary_fractions = {"zero": 0.0, "one": 1.0, "over": 1.5}
sample("boundary_without_replacement", boundary_rows, 1, False, boundary_fractions)
sample("boundary_with_replacement", boundary_rows, 1, True, boundary_fractions)
sample("large_poisson_mean", [("large", "only")], 1, True, {"large": 21.0})

sample(
    "missing_fraction",
    [("present", 1), ("missing", 2)],
    1,
    False,
    {"present": 1.0},
    seed=9,
)

empty_rows = [("a", "a0"), ("b", "b0")]
sample(
    "empty_partitions",
    empty_rows,
    5,
    False,
    {"a": 1.0, "b": 1.0},
    seed=17,
)
sample("empty_input", [], 5, True, {}, seed=17)

sc.stop()
