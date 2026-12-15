# Deploying spark-rust

No JVM, Hadoop or YARN. Three programs:

| Program | Role | Ports |
|---|---|---|
| `master` | scheduler, web UI, Unity Catalog, Jobs, Pipelines, Ingestion APIs | 7077 (cluster), 8080 (UI/API) |
| `worker` | executes tasks, shuffles over Arrow Flight | 50051, 50052 |
| `connect` | Spark Connect endpoint for PySpark / Spark clients | 15002 |

## One machine

```bash
deploy/install.sh                      # builds and installs into ~/.local/bin
spark-rust-master &                    # 127.0.0.1:7077, UI http://127.0.0.1:8080
spark-rust-worker 127.0.0.1:7077 &
SPARK_RUST_MASTER=sr://127.0.0.1:7077 spark-rust-connect
```

```python
from pyspark.sql import SparkSession
spark = SparkSession.builder.remote("sc://127.0.0.1:15002").getOrCreate()
```

## Several machines

```bash
# master (10.0.0.1)
spark-rust-master --host 10.0.0.1 --token "$TOKEN" --data-dir /srv/spark-rust
# each worker
spark-rust-worker 10.0.0.1:7077 --bind 10.0.0.2 --host 10.0.0.2 --cores 8 --work-dir /srv/spark-rust
# Connect (any machine)
SPARK_RUST_MASTER=sr://10.0.0.1:7077 SPARK_RUST_TOKEN="$TOKEN" \
SPARK_RUST_UC_URL=http://10.0.0.1:8080 SPARK_RUST_UC_TOKEN="$TOKEN" \
SPARK_RUST_CONNECT_ADDR=10.0.0.3:15002 spark-rust-connect
# client
spark = SparkSession.builder.remote("sc://10.0.0.3:15002/;token=" + TOKEN).getOrCreate()
```

With `--host 0.0.0.0`, set `SPARK_RUST_MASTER_ADVERTISE_HOST` to the name
workers use to reach the master (defaults to the hostname).

Data paths must be readable by every worker: a shared filesystem (NFS) at
the same path, or object storage (`s3://`, `gs://`, `abfss://`).

## Docker

```bash
deploy/docker/build.sh                                   # release binaries + image spark-rust:local
SPARK_RUST_TOKEN=$(openssl rand -hex 24) docker compose -f deploy/docker/compose.yaml up
```

Master, two workers, Connect and SeaweedFS (S3 at `http://s3:8333` inside the network). UI on http://localhost:8080 (asks
for the token), Connect on `sc://localhost:15002/;token=...`.

## Kubernetes

`deploy/k8s/spark-rust.yaml`: master Deployment, worker StatefulSet,
Connect Deployment, token from a Secret, and a `spark-rust-data`
ReadWriteMany claim. Workers drain on SIGTERM (running tasks finish) before
exiting; scale with `kubectl scale statefulset spark-rust-worker --replicas N`.

## Object storage

Credentials and endpoints come from the standard variables on every node:
`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`, `AWS_ENDPOINT`
(+ `AWS_ALLOW_HTTP=true` for MinIO), `GOOGLE_SERVICE_ACCOUNT`, `AZURE_*`.

## Security

- `SPARK_RUST_TOKEN` / `--token`: required bearer token for the web UI,
  REST APIs and Spark Connect. The master refuses to serve the UI/API
  beyond loopback without one, because jobs run SQL and Python.
- `SPARK_RUST_TLS_CERT` / `SPARK_RUST_TLS_KEY` (PEM): TLS for Spark Connect.
  Put the web UI behind a TLS reverse proxy.
- The scheduler/worker ports (7077, 50051-50052) have **no authentication**:
  keep them on a private network or service mesh with mTLS.
- Without a token the UI/API only answers requests whose Host is
  localhost/127.0.0.1 (DNS rebinding protection).
- Direct `s3://`/`gs://`/`abfss://` paths use the node's credentials, as in
  Spark; `SPARK_RUST_ALLOWED_BUCKETS=s3://a,s3://b` limits them to listed
  buckets. Unity Catalog grants apply to catalog tables, not raw paths.
- Unity Catalog grants are enforced for Connect sessions started with
  `SPARK_RUST_UC_PRINCIPAL`.

## JVM plugin (optional)

Only for Java/Scala UDFs and JARs without a native replacement. Install
the bridge (`cd plugins/jvm-bridge && gradle installDist`) and set
`SPARK_RUST_PLUGIN_HOME=plugins/jvm-bridge/build/install/jvm-bridge`; the
engine starts it on first use. Extra JARs: `SPARK_RUST_PLUGIN_CLASSPATH`.
On a cluster, every worker needs Java and the bridge too (Docker:
`WITH_JVM=1 deploy/docker/build.sh`): Java/Scala UDFs travel inside the
plan and run on the executors.

Existing JVM Spark apps (Java/Scala) run unchanged on top of the Spark
Connect client (`spark-connect-client-jvm` 4.x):

```java
SparkSession spark = org.apache.spark.sql.connect.SparkSession.builder()
    .remote("sc://master:15002/;token=...").getOrCreate();
spark.addArtifact("my-app.jar");   // needed for lambdas defined in the app
spark.udf().register("tag", (UDF1<Long, String>) v -> "v" + v, DataTypes.StringType);
spark.udf().registerJava("mask", "com.acme.Mask", DataTypes.StringType);
```

Run with `--add-opens=java.base/java.nio=ALL-UNNAMED` (Arrow, as with
Spark itself). PySpark's `spark.udf.registerJavaFunction` works the same.
Code written against `SparkContext`/RDDs has no Spark Connect form, in
Spark or here: port it to DataFrames.

## Known gaps

- Delta tables are read and written on local/shared filesystems only (not
  yet directly on object storage).
- No cluster-internal authentication; no HA master.
- Notebook tasks are not supported (use Python or SQL tasks).

### Uploaded JARs

`spark.addArtifacts("udfs.jar")` stores the JAR under `SPARK_RUST_ARTIFACT_DIR`
(default: a private `spark-rust-artifacts-<uid>` directory) and the JVM
bridge loads it on its next call. The bridge is one JVM per Connect server,
so uploaded JARs are visible to every session of that server; run one
Connect server per tenant when sessions must not share code.
