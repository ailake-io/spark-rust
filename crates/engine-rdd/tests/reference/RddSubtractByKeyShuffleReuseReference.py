from pyspark import SparkContext
with SparkContext(appName="SubtractByKeyShuffleReuse") as sc:
    sc.setLogLevel("ERROR")
    calls = sc.accumulator(0)
    def observe(pair):
        calls.add(1)
        return pair
    left = sc.parallelize([("alpha", 1), ("alpha", 2), ("beta", 3)], 3).map(observe)
    right = sc.parallelize([("beta", 4)], 2).map(observe)
    result = left.subtractByKey(right, 13)
    assert calls.value == 0
    assert sorted(result.collect()) == [("alpha", 1), ("alpha", 2)]
    assert calls.value == 4
    assert sorted(result.collect()) == [("alpha", 1), ("alpha", 2)]
    assert calls.value == 4
    print("ORACLE", sc.version, calls.value, flush=True)
