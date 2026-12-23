"""Native Connect cache storage levels, spill, snapshots, and cleanup."""
import os
import tempfile
from pathlib import Path
from pyspark import StorageLevel
from pyspark.sql import SparkSession
import spark_rust_rdd

spark_rust_rdd.install()
spark = SparkSession.builder.remote(os.environ.get("SPARK_REMOTE", "sc://127.0.0.1:16071")).getOrCreate()
root = Path(tempfile.mkdtemp(prefix="spark-rdd-disk-cache-e2e-"))


def stamp(marker):
    def run(values):
        import os
        from pathlib import Path
        with Path(marker).open("a") as output:
            output.write("partition\n")
        for value in values:
            yield (value, os.urandom(16))
    return run


try:
    sc = spark.sparkContext
    for index, level in enumerate([StorageLevel.MEMORY_ONLY, StorageLevel.DISK_ONLY, StorageLevel.MEMORY_AND_DISK]):
        before_dirs = set(Path('/tmp').glob('spark-rust-arrow-cache-*'))
        marker = root / f"calls-{index}"
        rdd = sc.parallelize(range(6), 3).mapPartitions(stamp(str(marker)))
        assert rdd.persist(level) is rdd
        assert rdd.getStorageLevel() == level
        assert not marker.exists(), "persist must not launch callbacks"
        first = sorted(rdd.collect())
        assert len(first) == 6
        assert sorted(rdd.collect()) == first
        assert len(marker.read_text().splitlines()) == 3
        created = set(Path('/tmp').glob('spark-rust-arrow-cache-*')) - before_dirs
        assert bool(created) == level.useDisk
        for directory in created:
            assert directory.stat().st_mode & 0o777 == 0o700, "cache directories must be private"
            assert (directory / '_SUCCESS').exists()
            assert len(list(directory.glob('*.arrow'))) == 3
        assert rdd.unpersist() is rdd
        assert rdd.getStorageLevel() == StorageLevel.NONE
        assert all(not directory.exists() for directory in created), "unpersist must clean backing files after readers finish"
        assert sorted(rdd.collect()) != first
        assert len(marker.read_text().splitlines()) == 6
    # Spark local mode accepts replicated/off-heap levels and keeps one local copy.
    for level in [StorageLevel.OFF_HEAP, StorageLevel.MEMORY_ONLY_2]:
        replicated = sc.parallelize([0], 1).map(lambda _: os.urandom(16)).persist(level)
        assert replicated.getStorageLevel() == level
        assert replicated.collect() == replicated.collect()
        replicated.unpersist()
    # This native DataFrame crosses the cache row budget without the separate
    # Python-worker input cap. The cache must spill, not re-run rand().
    before_dirs = set(Path('/tmp').glob('spark-rust-arrow-cache-*'))
    frame = spark.range(1_000_001, numPartitions=3).selectExpr('id', 'rand() AS nonce').persist(StorageLevel.MEMORY_AND_DISK)
    first = frame.orderBy('id').limit(20).collect()
    assert first == frame.orderBy('id').limit(20).collect()
    assert frame.count() == 1_000_001
    created = set(Path('/tmp').glob('spark-rust-arrow-cache-*')) - before_dirs
    assert created
    frame.unpersist()
    assert all(not directory.exists() for directory in created)
    print('RDD DISK CACHE OK', flush=True)
finally:
    spark.stop()
