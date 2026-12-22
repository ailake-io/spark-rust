import math

from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddMaxReference")
conf.set("spark.ui.enabled", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

values = sc.parallelize([3, 1, 5, 5, 2], 3)
print(f"MAX|plain={values.max()}|MIN|plain={values.min()}")

records = sc.parallelize(
    [(2, "a"), (8, "first"), (1, "b"), (8, "second")], 3
)
print(
    "KEY|"
    f"max={records.max(key=lambda row: row[0])}|"
    f"min={records.min(key=lambda row: row[0])}"
)

for label, sequence in [
    ("nan_first", [float("nan"), 1.0]),
    ("nan_last", [1.0, float("nan")]),
]:
    result = sc.parallelize(sequence, 1).max()
    print(f"FLOAT|{label}|nan={math.isnan(result)}|value={result}")

for label, records_with_nan in [
    ("nan_key_first", [(float("nan"), "nan"), (1.0, "one")]),
    ("nan_key_last", [(1.0, "one"), (float("nan"), "nan")]),
]:
    result = sc.parallelize(records_with_nan, 1).max(key=lambda row: row[0])
    print(f"KEY_FLOAT|{label}|nan={math.isnan(result[0])}|value={result}")

empty = sc.parallelize([], 3)
try:
    empty.max()
except Exception as error:
    print(f"EMPTY|type={type(error).__name__}|message={str(error)}")

sc.stop()
