import time

from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddApproxActionsReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.ui.showConsoleProgress", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")


def field(value, name):
    member = getattr(value, name)
    return member() if callable(member) else member


def bounded(value):
    mean = getattr(value, "mean", float(value))
    return (
        f"mean={mean}|confidence={field(value, 'confidence')}|"
        f"low={field(value, 'low')}|high={field(value, 'high')}"
    )


def complete(label, rdd, method):
    result = getattr(rdd, method)(60_000, 0.8)
    if hasattr(result, "getFinalValue"):
        final = result.getFinalValue()
        print(f"COMPLETE|{label}|{method}|{bounded(final)}|final={result.isFinal()}")
    elif all(hasattr(result, name) for name in ("confidence", "low", "high")):
        print(f"COMPLETE|{label}|{method}|{bounded(result)}")
    else:
        print(f"COMPLETE|{label}|{method}|scalar={result!r}|type={type(result).__name__}")


def initial(label, rdd, method, timeout_ms):
    result = getattr(rdd, method)(timeout_ms, 0.8)
    if hasattr(result, "initialValue"):
        value = result.initialValue()
        print(
            f"INITIAL|{label}|{method}|timeout={timeout_ms}|{bounded(value)}|"
            f"final={result.isFinal()}"
        )
    elif all(hasattr(result, name) for name in ("confidence", "low", "high")):
        print(f"INITIAL|{label}|{method}|timeout={timeout_ms}|{bounded(result)}")
    else:
        print(
            f"INITIAL|{label}|{method}|timeout={timeout_ms}|"
            f"scalar={result!r}|type={type(result).__name__}"
        )


values = sc.parallelize([1, 2, 3, 4, 5, 6, 7, 8], 4)
for method in ("countApprox", "sumApprox", "meanApprox"):
    complete("ordinary", values, method)

empty = sc.parallelize([], 4)
for method in ("countApprox", "sumApprox", "meanApprox"):
    complete("empty", empty, method)


def delayed_partition(index, rows):
    time.sleep(0.4)
    yield from rows


slow = sc.parallelize(range(16), 4).mapPartitionsWithIndex(delayed_partition)
for timeout_ms in (0, 10):
    for method in ("countApprox", "sumApprox", "meanApprox"):
        initial("slow", slow, method, timeout_ms)

# Let the deliberately timed-out jobs from the preceding probe drain first.
time.sleep(6)


def one_fast_partition(index, rows):
    if index != 0:
        time.sleep(1.0)
    yield from rows


def two_fast_partitions(index, rows):
    if index not in (0, 1):
        time.sleep(1.0)
    yield from rows


def java_approximation(rdd, method, timeout_ms, confidence):
    if method == "countApprox":
        mapped = rdd.mapPartitions(lambda rows: [float(sum(1 for _ in rows))])
        java_method = "sumApprox"
    elif method == "sumApprox":
        mapped = rdd.mapPartitions(lambda rows: [float(sum(rows))])
        java_method = "sumApprox"
    else:
        mapped = rdd.map(float)
        java_method = "meanApprox"

    java_rdd = mapped._to_java_object_rdd()
    double_rdd = sc._jvm.JavaDoubleRDD.fromRDD(java_rdd.rdd())
    return getattr(double_rdd, java_method)(timeout_ms, confidence)


def java_bounded(value):
    return (
        f"mean={value.mean()}|confidence={value.confidence()}|"
        f"low={value.low()}|high={value.high()}"
    )


def partial_case(label, rdd):
    for method in ("countApprox", "sumApprox", "meanApprox"):
        partial = java_approximation(rdd, method, 100, 0.8)
        first = partial.initialValue()
        print(
            f"PARTIAL|{label}|{method}|timeout=100|"
            f"initialValue={java_bounded(first)}"
        )
        final = partial.getFinalValue()
        print(f"PARTIAL|{label}|{method}|finalValue={java_bounded(final)}")


one_fast_source = sc.parallelize(range(1, 17), 4).mapPartitionsWithIndex(one_fast_partition)
partial_case("one-fast", one_fast_source)

two_fast_source = sc.parallelize(range(1, 17), 4).mapPartitionsWithIndex(two_fast_partitions)
# Warm the Python workers for partitions 0 and 1 before the 100ms measurement.
two_fast_source.take(8)
direct_count = two_fast_source.countApprox(100, 0.8)
print(
    f"PYTHON|two-fast|countApprox|type={type(direct_count).__name__}|"
    f"value={direct_count!r}"
)
# The Python countApprox wrapper returns the initial estimate and does not
# expose its Scala PartialResult. Let that asynchronous job drain before the
# underlying JavaDoubleRDD partials below.
time.sleep(2.2)
partial_case("two-fast", two_fast_source)

# Approximate jobs continue asynchronously after their initial timeout result.
time.sleep(6)
sc.stop()
