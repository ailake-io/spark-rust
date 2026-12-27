import json
import threading
import tempfile
from http.server import BaseHTTPRequestHandler, HTTPServer

from pyspark.sql import SparkSession

schema = {
    "type": "record",
    "name": "r",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "city", "type": "string", "default": "unknown"},
    ],
}


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        body = json.dumps(schema).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args):
        pass


server = HTTPServer(("127.0.0.1", 0), Handler)
threading.Thread(target=server.serve_forever, daemon=True).start()
spark = (
    SparkSession.builder.master("local[2]")
    .appName("AvroSchemaUrlReference")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
path = tempfile.mkdtemp() + "/input"
spark.createDataFrame([(7,)], ["id"]).write.format("avro").save(path)
url = f"http://127.0.0.1:{server.server_port}/schema"
rows = spark.read.format("avro").option("avroSchemaUrl", url).load(path).collect()
assert rows == [((7, "unknown"))]
print("ORACLE", spark.version, rows, flush=True)
spark.stop()
server.shutdown()
