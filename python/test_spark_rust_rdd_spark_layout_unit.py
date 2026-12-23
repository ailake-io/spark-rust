"""Spark layout helpers of the RDD client; no server required.

Expected values come from Spark 4.3.0 classic local mode and stream-lib 2.9.8.
"""
import unittest

import spark_rust_rdd as rdd


class SparkLayoutTest(unittest.TestCase):
    def test_parallelize_slices_like_pyspark(self):
        sizes = lambda c, n: [len(s) for s in rdd._slices(c, n)]
        self.assertEqual(sizes(list(range(10)), 4), [2, 2, 2, 4])
        self.assertEqual(sizes(list(range(3)), 5), [0, 1, 0, 1, 1])
        self.assertEqual(sizes(list(range(2050)), 2), [1024, 1026])
        self.assertEqual(sizes(range(10), 4), [2, 3, 2, 3])
        self.assertEqual(rdd._slices(range(0, 20, 3), 3), [[0, 3], [6, 9], [12, 15, 18]])

    def test_placement_keys_follow_spark_hash_partitioning(self):
        # DataFrame.repartition(4, id): 0 -> 1, 2 -> 0, 3 -> 3 (Spark 4.3.0).
        self.assertEqual([rdd._murmur3_long(v) % 4 for v in (0, 2, 3)], [1, 0, 3])
        for n in (1, 3, 7, 64):
            keys = rdd._placement_keys(n)
            self.assertEqual([rdd._murmur3_long(k) % n for k in keys], list(range(n)))

    def test_portable_hash_matches_pyspark(self):
        self.assertEqual(rdd._portable_hash(None), 0)
        self.assertEqual(rdd._portable_hash(7), 7)
        self.assertEqual(rdd._portable_hash((1, 2)), 3430029580082870073)

    def test_hyperloglog_matches_stream_lib(self):
        def estimate(values, p):
            reg = [0] * (1 << p)
            for v in values:
                h = rdd._murmur3_64(str(v).encode())
                w = ((h << p) & 0xFFFFFFFFFFFFFFFF) | (1 << (p - 1))
                reg[h >> (64 - p)] = max(reg[h >> (64 - p)], 65 - w.bit_length())
            return rdd._hll_cardinality(reg, p)

        # Spark: sc.parallelize(range(n), 3).countApproxDistinct() for n = 10, 1000, 5000.
        self.assertEqual([estimate(range(n), 9) for n in (10, 1000, 5000)], [10, 1006, 5082])


if __name__ == "__main__":
    unittest.main()
