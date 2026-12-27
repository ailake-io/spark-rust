from pyspark import SparkContext

with SparkContext(appName="SubtractShuffleReuse") as sc:
    sc.setLogLevel("ERROR")
    calls = sc.accumulator(0)

    def observe(value):
        calls.add(1)
        return value

    left = sc.parallelize([1, 1, 2, 3, 4], 3).map(observe)
    right = sc.parallelize([2, 9, 9], 2).map(observe)
    result = left.subtract(right, 13)
    assert calls.value == 0, calls.value
    first = sorted(result.collect())
    after_first = calls.value
    second = sorted(result.collect())
    after_second = calls.value
    assert first == [1, 1, 3, 4]
    assert second == first
    assert after_first == after_second == 8, (after_first, after_second)
    print("ORACLE", sc.version, first, after_first, after_second, flush=True)
