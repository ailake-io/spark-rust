"""Broadcast lifecycle differential; CLASSIC_RDD=1 uses Spark's own RDD API."""
import json
import os
from pathlib import Path

from pyspark.sql import SparkSession

classic = os.environ.get("CLASSIC_RDD") == "1"
if not classic:
    import spark_rust_rdd
    spark_rust_rdd.install()

spark = (SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", "2")
         if classic else SparkSession.builder.remote(os.environ["SPARK_REMOTE"])).getOrCreate()
result = {}


def failure(action):
    try:
        action()
    except Exception as error:
        return {"rejected": True, "type": type(error).__name__}
    return {"rejected": False}


try:
    sc = spark.sparkContext
    original = {"items": [1]}
    broadcast = sc.broadcast(original)
    original["items"].append(2)
    result["snapshot"] = list(broadcast.value["items"])
    broadcast.value["items"].append(3)
    result["driver_cache"] = list(broadcast.value["items"])
    plan = sc.parallelize([0, 1], 2).map(lambda _: broadcast.value["items"])
    result["worker_snapshot"] = plan.collect()

    def worker_operations(_):
        from pyspark import cloudpickle
        operations = []
        for name, operation in [("unpersist", broadcast.unpersist),
                                ("destroy", broadcast.destroy),
                                ("serialize", lambda: cloudpickle.dumps(broadcast))]:
            try:
                operation()
                operations.append((name, "accepted"))
            except Exception as error:
                condition = error.getCondition() if hasattr(error, "getCondition") else type(error).__name__
                operations.append((name, condition))
        return operations

    result["worker_operations"] = sc.parallelize([0], 1).map(worker_operations).collect()[0]
    result["readonly_value"] = failure(lambda: setattr(broadcast, "value", broadcast.value))
    result["unpersist_return"] = broadcast.unpersist(blocking=True)
    result["after_unpersist"] = plan.collect()
    result["destroy_return"] = broadcast.destroy(blocking=True)
    result["cached_value_after_destroy"] = list(broadcast.value["items"])
    result["destroyed_existing_plan"] = failure(plan.collect)
    result["destroyed_new_plan"] = failure(
        lambda: sc.parallelize([0], 1).map(lambda _: broadcast.value).collect())
    result["unpersist_destroyed"] = failure(broadcast.unpersist)
    result["destroy_twice"] = failure(broadcast.destroy)
    cold = sc.broadcast([9])
    cold.destroy(blocking=True)
    result["cold_value_after_destroy"] = failure(lambda: cold.value)

    if not os.environ.get("BROADCAST_OBSERVE_ONLY"):
        assert result["snapshot"] == [1], result
        assert result["driver_cache"] == [1, 3], result
        assert result["worker_snapshot"] == [[1], [1]], result
        assert result["after_unpersist"] == [[1], [1]], result
        assert result["cached_value_after_destroy"] == [1, 3], result
        assert result["unpersist_return"] is None and result["destroy_return"] is None, result
        assert result["worker_operations"] == [
            ("unpersist", "INVALID_BROADCAST_OPERATION"),
            ("destroy", "INVALID_BROADCAST_OPERATION"),
            ("serialize", "INVALID_BROADCAST_OPERATION"),
        ], result
        for key in ("readonly_value", "destroyed_existing_plan", "destroyed_new_plan",
                    "unpersist_destroyed", "destroy_twice", "cold_value_after_destroy"):
            assert result[key]["rejected"], (key, result)
    if os.environ.get("BROADCAST_REPORT"):
        Path(os.environ["BROADCAST_REPORT"]).write_text(json.dumps(result, indent=2) + "\n")
    print("BROADCAST_LIFECYCLE_OK", "classic" if classic else "native", flush=True)
finally:
    spark.stop()
