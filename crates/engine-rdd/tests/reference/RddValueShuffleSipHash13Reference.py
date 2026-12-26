from pyspark import SparkContext
with SparkContext(appName="RddValueShuffleReference") as sc:
    sc.setLogLevel("ERROR")
    left = sc.parallelize(["alpha", "beta", "alpha", "é", None, "gamma", "gamma"], 5)
    right = sc.parallelize(["beta", None, "é", "東京"], 8)
    for name, result in [
        ("distinct", left.distinct(13)),
        ("intersection", left.intersection(right)),
        ("subtract", left.subtract(right, 13)),
        ("subtract_null", left.subtract(sc.parallelize(["beta", "é"], 8))),
    ]:
        print("ORACLE", name, result.getNumPartitions(), result.glom().collect(), flush=True)
