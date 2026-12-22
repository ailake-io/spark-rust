from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddHistogramReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.task.maxFailures", "1")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

source = sc.parallelize([-2.0, 0.0, 1.5, 3.0, 8.0], 3)
calls = sc.accumulator(0)


def touch(value):
    global calls
    calls += 1
    return value


histogram = source.map(touch)
print(f"BEFORE|calls={calls.value}")
print(f"UNIFORM|result={histogram.histogram(4)}|calls={calls.value}")
integer_histogram = sc.parallelize([0, 1, 2, 3, 4], 2).histogram(4)
print(f"INTEGER|result={integer_histogram}")

explicit_source = sc.parallelize([-3.0, -2.0, 0.0, 1.5, 2.0, 3.0, 8.0, 9.0], 4)
print(f"EXPLICIT|counts={explicit_source.histogram([-2.0, 0.0, 2.0, 8.0])}")

constant = sc.parallelize([5.0, 5.0, 5.0], 2)
print(f"CONSTANT|result={constant.histogram(4)}")

empty = sc.parallelize([], 3)
try:
    empty.histogram(2)
except Exception as error:
    print(f"EMPTY_ERROR|raised=1|type={type(error).__name__}")

try:
    source.histogram(0)
except Exception as error:
    print(f"ZERO_BUCKETS|raised=1|type={type(error).__name__}")

try:
    explicit_source.histogram([0.0, 2.0, 1.0])
except Exception as error:
    print(f"UNSORTED|raised=1|type={type(error).__name__}")

for label, values in [
    ("NAN_FIRST", [float("nan"), 1.0]),
    ("NAN_LAST", [1.0, float("nan")]),
    ("NAN_ONLY", [float("nan")]),
    ("NAN_ONLY_MULTI", [float("nan"), float("nan")]),
    ("INFINITE", [1.0, float("inf")]),
]:
    try:
        result = sc.parallelize(values, 1).histogram(2)
        print(f"{label}|result={result}")
    except Exception as error:
        print(f"{label}|raised=1|type={type(error).__name__}")

try:
    nan_explicit = sc.parallelize([0.5, float("nan"), 1.5], 1).histogram([0.0, 1.0, 2.0])
    print(f"NAN_EXPLICIT|result={nan_explicit}")
except Exception as error:
    print(f"NAN_EXPLICIT|raised=1|type={type(error).__name__}")

try:
    nan_only_explicit = sc.parallelize([float("nan")], 1).histogram([0.0, 1.0, 2.0])
    print(f"NAN_ONLY_EXPLICIT|result={nan_only_explicit}")
except Exception as error:
    print(f"NAN_ONLY_EXPLICIT|raised=1|type={type(error).__name__}")

for label, buckets in [
    ("NAN_FINAL_BUCKET", [0.0, 1.0, float("nan")]),
    ("NAN_FIRST_BUCKET", [float("nan"), 1.0, 2.0]),
]:
    try:
        result = sc.parallelize([0.5, 1.5, float("nan")], 1).histogram(buckets)
        print(f"{label}|result={result}")
    except Exception as error:
        print(f"{label}|raised=1|type={type(error).__name__}")
sc.stop()
