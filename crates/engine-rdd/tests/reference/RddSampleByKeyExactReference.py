import sys

from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddSampleByKeyExactReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.ui.showConsoleProgress", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")
jvm = sc._jvm
print(f"PYTHON|version={sys.version.split()[0]}")

rows = (
    [("a", f"a{index}") for index in range(8)]
    + [("b", f"b{index}") for index in range(5)]
    + [("c", f"c{index}") for index in range(3)]
    + [("d", f"d{index}") for index in range(2)]
)


def pair_rdd(values, partitions):
    java_values = jvm.java.util.ArrayList()
    for key, value in values:
        java_values.add(jvm.scala.Tuple2(key, value))
    return sc._jsc.parallelizePairs(java_values, partitions)


def emit_sample(label, with_replacement, fractions, seed):
    java_fractions = jvm.java.util.HashMap()
    for key, fraction in fractions.items():
        java_fractions.put(key, float(fraction))
    sampled = pair_rdd(rows, 4).sampleByKeyExact(
        with_replacement, java_fractions, jvm.java.lang.Long(seed)
    )
    output = [(item._1(), item._2()) for item in sampled.collect()]
    repeated = [(item._1(), item._2()) for item in sampled.collect()]
    counts = {key: sum(1 for sample_key, _ in output if sample_key == key) for key in fractions}
    print(
        f"SAMPLE|{label}|python={sys.version.split()[0]}|partitions={sampled.getNumPartitions()}"
        f"|rows={output}|counts={counts}|repeat_equal={output == repeated}"
    )


fractions = {"a": 0.5, "b": 1.0, "c": 1.5, "d": 0.0}
emit_sample("without_replacement", False, fractions, 2024)
emit_sample("with_replacement", True, fractions, 2024)

for label, fraction in (("negative", -0.1), ("nan", float("nan"))):
    bad_fractions = jvm.java.util.HashMap()
    bad_fractions.put("a", fraction)
    try:
        pair_rdd([("a", "a0")], 1).sampleByKeyExact(False, bad_fractions, 9)
        print(f"INVALID|{label}|accepted=true")
    except Exception as error:
        print(f"INVALID|{label}|accepted=false|type={type(error).__name__}|message={error.java_exception.toString()}")

missing_fractions = jvm.java.util.HashMap()
missing_fractions.put("a", 1.0)
try:
    missing = pair_rdd([("a", "a0"), ("b", "b0")], 2).sampleByKeyExact(
        False, missing_fractions, 9
    )
    print(f"MISSING|rows={[(item._1(), item._2()) for item in missing.collect()]}")
except Exception as error:
    print(f"MISSING|type={type(error).__name__}|message={error.java_exception.toString()}")

single_zero = pair_rdd([("d", "d0")], 1).sampleByKeyExact(False, {"d": 0.0}, 2024)
print(f"ZERO_ONLY|rows={[(item._1(), item._2()) for item in single_zero.collect()]}")

empty = pair_rdd([], 3).sampleByKeyExact(False, jvm.java.util.HashMap(), 9)
print(f"EMPTY|partitions={empty.getNumPartitions()}|rows={empty.collect()}")
sc.stop()
