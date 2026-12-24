import sys

from pyspark import SparkConf, SparkContext, StorageLevel

conf = SparkConf().setMaster("local[2]").setAppName("RddStorageLevelReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.ui.showConsoleProgress", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")
print(f"PYTHON|version={sys.version.split()[0]}")


def emit(label, rdd):
    level = rdd.getStorageLevel()
    print(
        f"LEVEL|{label}|useDisk={level.useDisk}|useMemory={level.useMemory}"
        f"|useOffHeap={level.useOffHeap}|deserialized={level.deserialized}"
        f"|replication={level.replication}|str={level}"
    )


cached = sc.parallelize([1, 2, 3], 2)
emit("default", cached)
cached.cache()
emit("cache_before_action", cached)
print(f"VALUES|cache={cached.collect()}")
emit("cache_after_action", cached)
cached.unpersist()
emit("cache_after_unpersist", cached)

persisted = sc.parallelize([4, 5], 2)
persisted.persist()
emit("persist_before_action", persisted)
print(f"VALUES|persist={persisted.collect()}")
emit("persist_after_action", persisted)
persisted.unpersist()
emit("persist_after_unpersist", persisted)

disk_only = sc.parallelize([6, 7, 8], 2)
disk_only.persist(StorageLevel.DISK_ONLY)
emit("disk_only_before_action", disk_only)
print(f"VALUES|disk_only={disk_only.collect()}")
emit("disk_only_after_action", disk_only)
disk_only.unpersist()
emit("disk_only_after_unpersist", disk_only)

sc.stop()
