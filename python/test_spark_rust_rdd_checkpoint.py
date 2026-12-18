"""Checkpoint E2E against a spark-rust Connect server, including lazy lineage."""
import os
import tempfile
from pathlib import Path
from urllib.parse import unquote, urlparse

import spark_rust_rdd
from pyspark.sql import SparkSession

spark_rust_rdd.install()
spark = SparkSession.builder.remote(os.environ.get("SPARK_REMOTE", "sc://127.0.0.1:16071")).getOrCreate()
root = Path(tempfile.mkdtemp(prefix="spark-rdd-checkpoint-e2e-"))
sc = spark.sparkContext


def stamped(marker):
    def stamp(values):
        import uuid
        from pathlib import Path
        with Path(marker).open("a") as output:
            output.write("partition\n")
        for value in values:
            yield (uuid.uuid4().hex, value)
    return stamp


try:
    assert sc.getCheckpointDir() is None
    try:
        sc.parallelize([1], 1).checkpoint()
    except Exception as error:
        assert "checkpoint" in str(error).lower()
    else:
        raise AssertionError("durable checkpoint without directory must fail")
    for uri in ["hdfs:///tmp/checkpoint", "s3a://bucket/checkpoint"]:
        try:
            sc.setCheckpointDir(uri)
        except Exception:
            pass
        else:
            raise AssertionError("Hadoop checkpoint URI must be rejected")
    directory = root / "checkpoint with spaces"
    sc.setCheckpointDir(str(directory))
    assert sc.getCheckpointDir() == str(directory)
    marker = root / "source-calls"
    base = sc.parallelize(range(9), 3).mapPartitions(stamped(str(marker)))
    child = base.map(lambda pair: (pair[0], pair[1] * 10))
    grandchild = child.filter(lambda pair: pair[1] >= 30)
    # Build descendant plans before marking the ancestor: they must refresh.
    _ = child._df
    _ = grandchild._df
    assert not marker.exists()
    assert base.checkpoint() is None
    assert not base.isCheckpointed()
    assert not base.is_checkpointed
    assert not base.isLocallyCheckpointed()
    assert base.getCheckpointFile() is None
    assert not marker.exists(), "marking a checkpoint must not launch callbacks"
    assert not list(directory.glob("checkpoint-*"))
    first_child = sorted(child.collect())
    assert base.isCheckpointed() and base.is_checkpointed
    snapshot = sorted(base.collect())
    assert first_child == sorted((key, value * 10) for key, value in snapshot)
    assert sorted(grandchild.collect()) == sorted((key, value * 10) for key, value in snapshot if value >= 3)
    assert sorted(child.collect()) == first_child
    assert len(marker.read_text().splitlines()) == 3, "source must execute once per partition"
    parts = sorted(base.mapPartitionsWithIndex(lambda index, values: [(index, list(values))]).collect())
    assert [index for index, _ in parts] == [0, 1, 2]
    flattened = [value for _, values in parts for value in values]
    assert sorted(base.zipWithIndex().collect(), key=lambda pair: pair[1]) == list(zip(flattened, range(9)))
    assert len(marker.read_text().splitlines()) == 3
    checkpoint = Path(unquote(urlparse(base.getCheckpointFile()).path))
    assert checkpoint.is_dir() and (checkpoint / "_SUCCESS").exists()
    assert (checkpoint / "_partitions.json").exists()
    assert len(list(checkpoint.glob("*.arrow"))) == 3
    import json
    remote_id = base._checkpoint_relation_id
    key = f"spark.rust.checkpoint.{remote_id}.status"
    assert json.loads(spark.conf.get(key))["materialized"]
    try:
        spark.conf.set(key, "spoofed")
    except Exception:
        pass
    else:
        raise AssertionError("checkpoint status must be read-only")
    other = spark.newSession()
    assert other.sparkContext.getCheckpointDir() is None
    try:
        other.conf.get(key)
    except Exception:
        pass
    else:
        raise AssertionError("checkpoint status must be isolated by session")
    other.stop()
    local_marker = root / "local-source-calls"
    local = sc.parallelize(range(4), 3).mapPartitions(stamped(str(local_marker)))
    assert local.localCheckpoint() is None
    assert local.isLocallyCheckpointed()
    assert not local.isCheckpointed() and not local_marker.exists()
    local_first = sorted(local.collect())
    assert local.isCheckpointed()
    assert sorted(local.collect()) == local_first
    assert local.getCheckpointFile() is None
    assert len(local_marker.read_text().splitlines()) == 3
    empty = sc.parallelize([], 3)
    empty.checkpoint()
    assert not empty.isCheckpointed()
    assert empty.glom().collect() == [[], [], []]
    assert empty.isCheckpointed() and empty.getNumPartitions() == 3
    assert len(marker.read_text().splitlines()) == 3
    print("RDD CHECKPOINT OK", flush=True)
finally:
    spark.stop()
