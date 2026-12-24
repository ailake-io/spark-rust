from pyspark import SparkConf, SparkContext


conf = SparkConf().setMaster("local[2]").setAppName("RddCountApproxDistinctReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.ui.showConsoleProgress", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")


def emit(label, values, partitions, relative_sds=(0.05,)):
    rdd = sc.parallelize(values, partitions)
    distinct = len(set(values))
    for relative_sd in relative_sds:
        estimate = rdd.countApproxDistinct(relative_sd)
        print(
            f"ESTIMATE|{label}|relativeSD={relative_sd}|distinct={distinct}|"
            f"estimate={estimate}"
        )


emit("integers", list(range(1000)), 4, (0.05, 0.1, 0.01))
emit("integers_duplicates", [1, 2, 1, 3, 2, 1, 4, 4, 4, 4], 4, (0.05, 0.1))
emit("strings", [f"key-{index:04d}" for index in range(1000)], 4, (0.05, 0.1, 0.01))
emit("tuples", [(index % 17, f"group-{index % 11}", index) for index in range(1000)], 4, (0.05, 0.1, 0.01))
emit("empty", [], 4, (0.05, 0.1))
sc.stop()
