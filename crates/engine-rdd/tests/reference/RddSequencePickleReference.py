import os
import sys
import tempfile
from pathlib import Path

from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local[2]").setAppName("RddSequencePickleReference")
conf.set("spark.ui.enabled", "false")
conf.set("spark.ui.showConsoleProgress", "false")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

root = Path(tempfile.mkdtemp(prefix="spark-rdd-seq-pickle-"))

sequence_path = root / "sequence"
sequence_input = [(1, "a"), (2, "é"), (3, "c")]
sc.parallelize(sequence_input, 2).saveAsSequenceFile(str(sequence_path))
read_sequence = sc.sequenceFile(
    str(sequence_path),
    "org.apache.hadoop.io.IntWritable",
    "org.apache.hadoop.io.Text",
).collect()
print(f"SEQUENCE|values={read_sequence}|parts={sorted(p.name for p in sequence_path.glob('part-*'))}|success={(sequence_path / '_SUCCESS').exists()}")
for part in sorted(sequence_path.glob("part-*")):
    data = part.read_bytes()
    print(f"SEQUENCE_FILE|name={part.name}|length={len(data)}|prefix={data[:100].hex()}")

empty_path = root / "sequence-empty"
try:
    sc.parallelize([], 3).map(lambda value: (value, value)).saveAsSequenceFile(str(empty_path))
    empty_read = sc.sequenceFile(
        str(empty_path),
        "org.apache.hadoop.io.IntWritable",
        "org.apache.hadoop.io.IntWritable",
    ).collect()
    print(f"EMPTY_SEQUENCE|values={empty_read}|parts={sorted(p.name for p in empty_path.glob('part-*'))}|sizes={[p.stat().st_size for p in sorted(empty_path.glob('part-*'))]}|success={(empty_path / '_SUCCESS').exists()}")
except Exception as error:
    root_message = str(getattr(error, "java_exception", error)).splitlines()[0]
    print(f"EMPTY_SEQUENCE_ERROR|type={type(error).__name__}|message={root_message}")

pickle_path = root / "pickle-batch-one"
pickle_input = [10, 20, 30, 40]
sc.parallelize(pickle_input, 2).saveAsPickleFile(str(pickle_path), batchSize=1)
read_pickle = sc.pickleFile(str(pickle_path)).collect()
print(f"PICKLE|values={read_pickle}|parts={sorted(p.name for p in pickle_path.glob('part-*'))}|success={(pickle_path / '_SUCCESS').exists()}")
for part in sorted(pickle_path.glob("part-*")):
    data = part.read_bytes()
    print(f"PICKLE_FILE|name={part.name}|length={len(data)}|prefix={data[:100].hex()}")

pickle_auto_path = root / "pickle-auto"
sc.parallelize(["x", "y", "z"], 2).saveAsPickleFile(str(pickle_auto_path), batchSize=0)
print(f"PICKLE_AUTO|values={sc.pickleFile(str(pickle_auto_path)).collect()}")

empty_pickle_path = root / "pickle-empty"
sc.parallelize([], 3).saveAsPickleFile(str(empty_pickle_path), batchSize=0)
print(f"EMPTY_PICKLE|values={sc.pickleFile(str(empty_pickle_path)).collect()}|parts={len(list(empty_pickle_path.glob('part-*')))}|success={(empty_pickle_path / '_SUCCESS').exists()}")

existing_path = root / "already-exists"
existing_path.mkdir()
try:
    sc.parallelize([(1, 2)], 1).saveAsSequenceFile(str(existing_path))
except Exception as error:
    print(f"EXISTING_PATH|type={type(error).__name__}|message={str(error).splitlines()[0]}")
else:
    print("EXISTING_PATH|unexpected-success")

if len(sys.argv) > 1:
    rust_root = Path(sys.argv[1])
    rust_sequence = sc.sequenceFile(
        str(rust_root / "sequence-text"),
        "org.apache.hadoop.io.IntWritable",
        "org.apache.hadoop.io.Text",
    ).collect()
    print(f"RUST_SEQUENCE|values={sorted(rust_sequence)}")
    rust_empty_sequence = sc.sequenceFile(
        str(rust_root / "sequence-empty"),
        "org.apache.hadoop.io.IntWritable",
        "org.apache.hadoop.io.IntWritable",
    ).collect()
    print(f"RUST_EMPTY_SEQUENCE|values={rust_empty_sequence}")
    rust_pickle = sc.pickleFile(str(rust_root / "pickle-batches")).collect()
    print(f"RUST_PICKLE|values={sorted(rust_pickle)}")
    rust_empty_pickle = sc.pickleFile(str(rust_root / "pickle-empty")).collect()
    print(f"RUST_EMPTY_PICKLE|values={rust_empty_pickle}")

sc.stop()
