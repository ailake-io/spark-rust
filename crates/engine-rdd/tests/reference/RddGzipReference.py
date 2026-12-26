from pathlib import Path
from tempfile import TemporaryDirectory
import gzip
from pyspark import SparkContext

with SparkContext(appName="RddGzipReference") as sc, TemporaryDirectory() as tmp:
    sc.setLogLevel("ERROR")
    output = Path(tmp) / "output"
    sc.parallelize(["alpha", "é"], 4).saveAsTextFile(
        str(output), "org.apache.hadoop.io.compress.GzipCodec"
    )
    files = sorted(output.glob("part-*"))
    assert [p.name for p in files] == [f"part-{i:05}.gz" for i in range(4)]
    assert [gzip.decompress(p.read_bytes()) for p in files] == [
        b"", b"alpha\n", b"", "é\n".encode()
    ]
    assert (output / "_SUCCESS").is_file()
    print("ORACLE", sc.version, [p.name for p in files], flush=True)
