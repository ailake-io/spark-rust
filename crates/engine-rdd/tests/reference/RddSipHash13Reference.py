import sys
from pyspark import SparkContext
from pyspark.core.rdd import portable_hash


with SparkContext(appName="RddSipHash13Reference") as sc:
    sc.setLogLevel("ERROR")
    keys = ["alpha", "beta", "gamma", "delta", "é", "東京", "𝄞", "abcdefghijk", ""]

    def layout(pairs):
        return dict(
            pairs.mapPartitionsWithIndex(
                lambda index, rows: ((key, index) for key, _ in rows)
            ).collect()
        )

    strings = layout(sc.parallelize([(key, 1) for key in keys], 3).partitionBy(13))
    tuples = layout(sc.parallelize([((key, 7), 1) for key in keys], 3).partitionBy(13))
    left = sc.parallelize([("alpha", 1), ("beta", 2), ("é", 3)], 3)
    right = sc.parallelize([("beta", None)], 2)
    difference = layout(left.subtractByKey(right, 13))
    print("ORACLE", sc.version, sys.version, sys.hash_info.algorithm, flush=True)
    print("ORACLE", strings, tuples, difference, portable_hash(None), flush=True)

    if sys.hash_info.algorithm == "siphash13":
        assert [strings[key] for key in keys] == [8, 11, 8, 9, 1, 5, 2, 12, 0]
        assert [tuples[(key, 7)] for key in keys] == [4, 10, 2, 0, 3, 3, 1, 9, 8]
        assert difference == {"alpha": 8, "é": 1}
        assert portable_hash(None) == 0
