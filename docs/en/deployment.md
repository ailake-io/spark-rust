[Português](../pt/implantacao.md) | **English**

# Deployment

No JVM, Hadoop or YARN. Three programs:

| Program | Role | Ports |
|---|---|---|
| `master` | scheduler, web UI, Unity Catalog, Jobs, Pipelines and Ingestion APIs | 7077 (cluster), 8080 (UI/API) |
| `worker` | runs tasks, shuffles over Arrow Flight | 50051, 50052 |
| `connect` | Spark Connect endpoint for PySpark, Scala/Java and other Spark clients | 15002 |

Without a master, `connect` runs every query in its own process (local mode).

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
SPARK_RUST_TLS_CERT=/etc/spark-rust/connect.pem SPARK_RUST_TLS_KEY=/etc/spark-rust/connect.key \
SPARK_RUST_CONNECT_ADDR=10.0.0.3:15002 spark-rust-connect
```

```bash
# On the client, before starting the Python process
export GRPC_DEFAULT_SSL_ROOTS_FILE_PATH=/etc/spark-rust/ca.pem
```

```python
spark = SparkSession.builder.remote(
    "sc://10.0.0.3:15002/;use_ssl=true;token=" + TOKEN
).getOrCreate()
```

The Connect certificate must be signed by the CA trusted by the client and
include IP `10.0.0.3` in its Subject Alternative Name (or use a DNS name covered
by the certificate in the URL). With PySpark 4.3, a token with a remote host
selects TLS; `use_ssl=false` does not disable this. For a local connection
without TLS and with a token, use `localhost`, as in the Docker example.

With `--host 0.0.0.0`, set `SPARK_RUST_MASTER_ADVERTISE_HOST` to the name
workers use to reach the master (default: the machine's hostname).

Data paths must be readable by every worker: a shared filesystem (NFS) at
the same path, or object storage (`s3://`, `gs://`, `abfss://`).

## Docker

Published multi-arch Linux images (`linux/amd64` and `linux/arm64`) are hosted
on GitHub Container Registry at `ghcr.io/ailake-io/spark-rust`:

```bash
# Run with the published GHCR image (default in deploy/docker/compose.yaml)
SPARK_RUST_TOKEN=$(openssl rand -hex 24) docker compose -f deploy/docker/compose.yaml up

# Or build locally (with optional Java + JVM bridge)
deploy/docker/build.sh                  # release binaries + image spark-rust:local
WITH_JVM=1 deploy/docker/build.sh       # same, with Java and the JVM bridge (Java/Scala UDFs)
SPARK_RUST_IMAGE=spark-rust:local SPARK_RUST_TOKEN=$(openssl rand -hex 24) \
  docker compose -f deploy/docker/compose.yaml up
```

Master, two workers, Connect and SeaweedFS (S3 at `http://s3:8333` inside the
network). UI on http://localhost:8080 (asks for the token), Connect on
`sc://localhost:15002/;token=...`. Each container is capped at
`NODE_MEMORY` (default `3g`).

If Docker reports `all predefined address pools have been fully subnetted`,
choose an unused subnet that does not overlap host routes or Docker networks
and use the optional override (the CIDR below is only an example):

```bash
SPARK_RUST_TOKEN="$TOKEN" SPARK_RUST_SUBNET=10.250.16.0/24 \
  docker compose -f deploy/docker/compose.yaml -f deploy/docker/compose-subnet.yaml up
```

## Kubernetes

`deploy/k8s/spark-rust.yaml`: master Deployment, worker StatefulSet, Connect
Deployment and its `spark-rust-connect` Service, token from a Secret, the
`spark-rust-data` ReadWriteMany claim (20 Gi; ReadWriteOnce is enough on a
single node such as kind or minikube) holding the warehouse
(`SPARK_RUST_WAREHOUSE_DIR=/data/warehouse`, shared so workers write where
Connect reads) and a NetworkPolicy that keeps the cluster ports private. Workers drain on
SIGTERM (running tasks finish) before exiting; scale with
`kubectl scale statefulset spark-rust-worker --replicas N`.

The manifest disables automatic Service environment variables to avoid a
collision with `SPARK_RUST_MASTER_PORT`. Workers advertise their pod IP to the
scheduler, avoiding the DNS publication race during registration. The headless
Service also publishes names before `Ready`. An initContainer waits for the
scheduler port before starting the worker. Create the Secret before applying
the manifest.
For local access to Connect:

```bash
kubectl port-forward svc/spark-rust-connect 15002:15002
```

Use `sc://localhost:15002/;token=...` through this tunnel.

## Object storage

Credentials and endpoints come from the standard variables on every node:
`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`, `AWS_ENDPOINT`
(+ `AWS_ALLOW_HTTP=true` for local S3 servers), `GOOGLE_SERVICE_ACCOUNT`,
`AZURE_*`.

All formats, Delta and Iceberg are read and written there. Delta and Iceberg
commits use the store's conditional writes (S3 `If-None-Match`, GCS
`ifGenerationMatch=0`, Azure `If-None-Match`), so concurrent writers to one
table never lose a commit. Validated against S3 (moto, floci, SeaweedFS,
MinIO), Azure (Azurite, floci-az, including hierarchical namespaces) and GCS (floci-gcp); the
GCS emulators ignore the precondition, so concurrent GCS commits were checked
only by reading the client code.

Oracle Cloud (OCI) Object Storage uses `oci://bucket@namespace/path`, as the
Oracle HDFS connector does, through OCI's S3-compatible API: set
`OCI_REGION` (for example `us-ashburn-1`) and a Customer Secret Key as
`OCI_ACCESS_KEY_ID`/`OCI_SECRET_ACCESS_KEY` (the `AWS_*` variables also
work). The endpoint `https://<namespace>.compat.objectstorage.<region>.oraclecloud.com`
is derived from the path; `OCI_S3_ENDPOINT` overrides it.

## High availability

Run two or more masters with the same `SPARK_RUST_HOME` on shared storage
(NFS, a ReadWriteMany volume). One holds an exclusive lock on
`leader.lock` and serves; the others wait as standbys without listening
and take over when the leader exits (catalog, jobs, pipelines and
ingestion state live in that directory). Give workers and Connect servers
the whole list, `SPARK_RUST_MASTER=sr://m1:7077,m2:7077`: they use the one
that is listening. A worker exits when its master goes away, so run it
under a supervisor that restarts it (Docker `restart: unless-stopped`,
Kubernetes, systemd `Restart=always`). Put the web UI/REST port behind a
load balancer that checks `/health`, and point `SPARK_RUST_UC_URL` at it.
The lock needs a filesystem with working `flock` (local disks, NFSv4).

## Security

- `SPARK_RUST_TOKEN` / `--token`: bearer token for the web UI, REST APIs and
  Spark Connect. The master refuses to serve the UI/API beyond loopback
  without one, because jobs run SQL and Python.
- `SPARK_RUST_TLS_CERT` / `SPARK_RUST_TLS_KEY` (PEM): TLS for Spark Connect.
  Put the web UI behind a TLS reverse proxy.
- The scheduler/worker ports (7077, 50051-50052) use **mutual TLS** when
  `SPARK_RUST_CLUSTER_TLS_CERT`, `SPARK_RUST_CLUSTER_TLS_KEY` and
  `SPARK_RUST_CLUSTER_TLS_CA` (PEM files) are set on every master, worker and
  Connect server: each node then accepts only peers presenting a certificate
  signed by that CA. Certificates must carry the name `spark-rust-cluster`
  (or `SPARK_RUST_CLUSTER_TLS_DOMAIN`) and allow both server and client use:

  ```bash
  openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.pem -days 3650 -subj "/CN=spark-rust-ca"
  openssl req -newkey rsa:2048 -nodes -keyout node.key -out node.csr -subj "/CN=node"
  printf "subjectAltName=DNS:spark-rust-cluster\nextendedKeyUsage=serverAuth,clientAuth\n" > ext
  openssl x509 -req -in node.csr -CA ca.pem -CAkey ca.key -CAcreateserial -out node.pem -days 825 -extfile ext
  ```

  Without them the ports have no authentication: they listen on 127.0.0.1 by
  default, Docker Compose keeps them on its internal network and the
  Kubernetes manifest restricts them with a NetworkPolicy.
- Java/Scala UDFs and distributed Python `mapInPandas` (`PythonMapPartitionsExec`)
  sent to workers are HMAC-signed with `SPARK_RUST_CLUSTER_SECRET` (or
  `SPARK_RUST_TOKEN`); without a secret the cluster refuses them.
- Users: give people their own token (Users tab) with a profile instead of
  sharing `SPARK_RUST_TOKEN`. Non-administrators get restricted Spark
  Connect sessions (no UDFs, file paths or artifacts), so only
  administrators can run code next to the server's credentials; set
  `SPARK_RUST_UC_URL` and `SPARK_RUST_UC_TOKEN` on the Connect server so it
  can check user tokens. See [platform](platform.md#users-profiles-and-access).
- Workers serve their recent log lines to the master on their port + 2
  (`--log-port`): with `SPARK_RUST_CLUSTER_TLS_*` over mutual TLS (only
  holders of a certificate signed by the cluster CA can read them; no token
  is sent), otherwise only on loopback.
- Without a token, requests that change state (POST, PATCH, DELETE) coming
  from another site in a browser are refused (CSRF).
- Without a token the UI/API only answers requests whose Host is
  localhost/127.0.0.1 (DNS rebinding protection).
- Direct `s3://`/`gs://`/`abfss://` paths use the node's credentials, as in
  Spark; `SPARK_RUST_ALLOWED_BUCKETS=s3://a,s3://b` limits them to the listed
  buckets (Azure: `abfss://container@account.dfs.core.windows.net`). Unity
  Catalog grants apply to catalog tables, not to raw paths.
- Unity Catalog grants are enforced for Connect sessions started with
  `SPARK_RUST_UC_PRINCIPAL`. As in Databricks, `CREATE TABLE ... LOCATION`
  needs `USE_CATALOG`, `USE_SCHEMA` and `CREATE_TABLE` on the schema plus
  `CREATE_EXTERNAL_TABLE` on an external location containing the path
  (`POST /api/2.1/unity-catalog/external-locations` with `name` and `url`,
  then `PATCH .../permissions/external_location/<name>`). External
  locations may not overlap each other, and no table may share storage
  with another table, a volume or the managed storage.
- Text files on object storage are streamed line by line (one partition per
  file, lines up to 256 MiB); `wholetext` keeps its 64 MiB per file / 256 MiB
  total limits. ORC is read by byte ranges.

## Environment variables

| Variable | Used by | Meaning |
|---|---|---|
| `SPARK_RUST_CONNECT_ADDR` | connect | listen address (default `127.0.0.1:15002`) |
| `SPARK_RUST_MASTER` | connect | `sr://host:7077` to run on a cluster |
| `SPARK_RUST_TOKEN` | all | bearer token (UI, APIs, Connect) and default cluster secret |
| `SPARK_RUST_CLUSTER_SECRET` | all | key that signs JVM UDFs and distributed `mapInPandas` sent to workers |
| `SPARK_RUST_CLUSTER_TLS_CERT`, `_KEY`, `_CA` | all | cluster mutual TLS (PEM files) |
| `SPARK_RUST_TLS_CERT`, `SPARK_RUST_TLS_KEY` | connect | TLS certificate and key (PEM) |
| `SPARK_RUST_HOME` / `--data-dir` | master | catalog, jobs and pipelines state |
| `SPARK_RUST_MASTER_ADVERTISE_HOST` | master | host name workers use for callbacks |
| `SPARK_RUST_UC_URL`, `SPARK_RUST_UC_TOKEN` | connect | Unity Catalog served by a master |
| `SPARK_RUST_UC_DIR` | connect | local Unity Catalog directory (no master) |
| `SPARK_RUST_UC_PRINCIPAL` | connect | user whose grants are enforced |
| `SPARK_RUST_ALLOWED_BUCKETS` | all | allow-list for direct object storage paths |
| `SPARK_RUST_WAREHOUSE_DIR` | connect | `saveAsTable` location |
| `SPARK_RUST_ARTIFACT_DIR` | connect, worker | uploaded JARs (shared by all nodes on a cluster) |
| `SPARK_RUST_PLUGIN_HOME` | connect, worker | installed JVM bridge (started on first use); enables Java/Scala UDFs, `CREATE FUNCTION ... AS 'class'`, JDBC, `reflect`, ImageIO-only image formats, RDD Hadoop formats and Scala streaming callbacks |
| `SPARK_RUST_PLUGIN_CLASSPATH` | connect, worker | extra JARs for the JVM bridge (JDBC drivers, UDFs) |
| `SPARK_RUST_PLUGIN_TIMEOUT_SECONDS` | connect, worker | JVM call timeout (default 300) |
| `SPARK_RUST_PLUGIN_ADDR` | connect, worker | address of a running bridge (default `http://127.0.0.1:15053`) |
| `SPARK_RUST_PLUGIN_TOKEN` | connect, worker, bridge | bridge secret; generated per process when the engine starts the bridge, required on both sides when running it by hand |
| `SPARK_RUST_PLUGIN_BIND` | bridge | bridge listen address (default `127.0.0.1`) |
| `SPARK_HOME` | connect | Spark 4.3 distribution whose `jars/connect-repl` holds the Connect JVM client used by Scala callbacks |
| `SPARK_RUST_DUCKDB` | connect | `duckdb` executable for the DuckDB/DuckLake plugin |
| `SPARK_RUST_DUCKDB_QUERY` | connect | `1` enables `format("duckdb")` with client SQL |
| `SPARK_RUST_PYTHON_EXECUTABLE` | connect, worker | Python used for Python UDFs |
| `SPARK_RUST_AVRO_SCHEMA_CA_CERT` | connect | additional PEM root CA certificate for HTTPS `avroSchemaUrl` (also honors `SSL_CERT_FILE`) |
| `SPARK_RUST_PYSPARK_HASH_PROFILE` | connect, worker | CPython hash profile for `engine-rdd` (`auto`, `siphash13`, `siphash24`) |
| `SPARK_RUST_CARTESIAN_SPILL_BYTES` | connect, worker | per-task spill threshold in bytes for Python RDD `cartesian` (default `4194304`) |
| `SPARK_RUST_EXECUTOR_TIMEOUT_SECS` | master | heartbeat timeout before marking a worker dead and rescheduling tasks (default 180) |
| `SPARK_RUST_EXPIRE_DEAD_EXECUTOR_SECS` | master | dead-worker sweep interval in seconds (default 15) |
| `SPARK_RUST_EXECUTOR_HEARTBEAT_SECS` | worker | worker-to-master heartbeat interval in seconds (default 60) |
| `RUST_LOG` | all | log level (`warn` by default) |

## Known gaps

- On a cluster, remote text in line mode still passes through the driver
  (it has no file-scan form yet), so very large text should be split into
  several files or read locally per executor.
- On a master failover, read queries that had not returned rows yet are
  resubmitted on the new leader (waiting up to
  `SPARK_RUST_FAILOVER_TIMEOUT_SECS`, default 120); staged writes (Parquet,
  CSV, JSON, Avro) automatically retry on the newly elected leader via the
  active-leader cache, and supplying `commitId` (or
  `spark.rust.write.commitId`) enables the two-phase lease-fenced
  `WriteCommitLedger`: generation-stamped exclusive lease locks
  (`O_CREAT|O_EXCL` locally / `PutMode::Create` on object storage), automatic
  lease heartbeat across staging/backup/promotion/commit, phased
  `BackingUp`/`Promoting` `.pending.json` manifests with safe backup
  preservation on overwrite restore failures, non-overwriting file promotion
  (`If-None-Match: *` / `hard_link`), atomic exclusive creation of
  `<commit_id>.json` (recording both committed `files` and `success_files`),
  race-free fenced cleanup verified live on MinIO `s3://`, and idempotent
  `_SUCCESS` recovery.
  Queries that were already streaming rows fail and must be retried by the
  client. A master stopped with SIGTERM first finishes its running queries.
- `SparkContext`/RDD code has no Spark Connect form; see
  [legacy JVM code](legacy-jvm.md).
