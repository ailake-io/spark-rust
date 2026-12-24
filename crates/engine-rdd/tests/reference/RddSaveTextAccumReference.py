import tempfile
from pathlib import Path

from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddSaveTextAccumReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.ui.showConsoleProgress", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")
root = Path(tempfile.mkdtemp(prefix="spark-rdd-save-text-"))

calls = sc.accumulator(0)


def touch_partition(index, values):
    global calls
    calls += 1
    return values


source = sc.parallelize(["a", "b", "c"], 4).mapPartitionsWithIndex(touch_partition)
output = root / "first"
source.saveAsTextFile(str(output))
parts = sorted(output.glob("part-*"))
print(
    f"WRITE|values={[part.read_text().splitlines() for part in parts]}"
    f"|parts={len(parts)}|calls={calls.value}|success={(output / '_SUCCESS').exists()}"
)

second_output = root / "second"
source.saveAsTextFile(str(second_output))
print(f"REPEAT|calls={calls.value}|parts={len(list(second_output.glob('part-*')))}")

empty_calls = sc.accumulator(0)


def touch_empty(index, values):
    global empty_calls
    empty_calls += 1
    return values


empty_output = root / "empty"
sc.parallelize([], 4).mapPartitionsWithIndex(touch_empty).saveAsTextFile(str(empty_output))
print(
    f"EMPTY|calls={empty_calls.value}|parts={len(list(empty_output.glob('part-*')))}"
    f"|sizes={[path.stat().st_size for path in sorted(empty_output.glob('part-*'))]}"
)

existing = root / "existing"
existing.mkdir()
existing_calls = sc.accumulator(0)


def touch_existing(value):
    global existing_calls
    existing_calls += 1
    return value


try:
    sc.parallelize([1, 2], 2).map(touch_existing).saveAsTextFile(str(existing))
except Exception as error:
    print(f"EXISTING|type={type(error).__name__}|calls={existing_calls.value}")
else:
    print("EXISTING|unexpected-success")

sc.stop()
