[Português](../pt/plataforma.md) | **English**

# Platform: Unity Catalog, pipelines, jobs and ingestion

The master serves a Databricks-style platform next to the cluster, with REST
APIs shaped like Databricks' and a web UI at `http://<master>:8080`. Every
`/api` call needs `Authorization: Bearer $SPARK_RUST_TOKEN` (see
[deployment](deployment.md#security)).

## Unity Catalog

Three-level names (`catalog.schema.table`), Delta tables, volumes, grants and
lineage. Connect sessions use it when started with `SPARK_RUST_UC_URL` (a
master) or `SPARK_RUST_UC_DIR` (local directory):

```sql
CREATE TABLE main.default.sales AS SELECT * FROM VALUES (1, 'a', 10.5) AS t(id, name, amount);
INSERT INTO main.default.sales VALUES (2, 'b', 3.0);
SELECT sum(amount) FROM main.default.sales;
DROP TABLE main.default.sales;
```

Grants are enforced for sessions started with `SPARK_RUST_UC_PRINCIPAL=<user>`
(`USE_CATALOG`, `USE_SCHEMA`, `SELECT`, `MODIFY`, ...):

```bash
curl -X PATCH -H "Authorization: Bearer $T" http://master:8080/api/2.1/unity-catalog/permissions/table/main.default.sales \
  -d '{"changes":[{"principal":"bob","add":["SELECT"]}]}'
```

API (`/api/2.1/unity-catalog`): `catalogs`, `schemas`, `tables`, `volumes`
(GET/POST, and GET/DELETE by full name), `permissions/{securable}/{name}`
(GET/PATCH), `lineage/{table}` (GET).

## Declarative pipelines (Lakeflow-style)

SQL files with streaming tables, materialized views, expectations and CDC:

```sql
CREATE OR REFRESH STREAMING TABLE bronze AS
  SELECT * FROM STREAM(read_files('s3://landing/orders', format => 'csv'));
CREATE OR REFRESH MATERIALIZED VIEW silver (
  CONSTRAINT positive EXPECT (amount > 0) ON VIOLATION DROP ROW
) AS SELECT id, amount FROM bronze;
CREATE STREAMING TABLE customers;
AUTO CDC INTO customers FROM STREAM(changes) KEYS (id)
  APPLY AS DELETE WHEN op = 'D' SEQUENCE BY ts COLUMNS * EXCEPT (op) STORED AS SCD TYPE 1;
```

Streaming tables are incremental (each update reads only new files);
`ON VIOLATION FAIL UPDATE` stops the update. API (`/api/2.0/pipelines`):
create/list, get/delete, `{id}/updates` (start, list), `{id}/events`,
`{id}/stop`.

## Jobs

DAGs of SQL, Python and pipeline tasks with dependencies, retries, timeouts,
cron schedules and cancellation; downstream tasks of a failure end as
`UPSTREAM_FAILED`. API (`/api/2.2/jobs`): `create`, `reset`, `delete`, `list`,
`get`, `run-now`, `runs/list`, `runs/get`, `runs/cancel`.

```json
{"name": "nightly", "tasks": [
  {"task_key": "load", "sql_task": {"query": "INSERT INTO main.default.t SELECT ..."}, "max_retries": 2},
  {"task_key": "report", "depends_on": [{"task_key": "load"}], "spark_python_task": {"python_file": "/jobs/report.py"}}
]}
```

Notebook tasks (`"notebook_task": {"notebook_path": "/jobs/report", "base_parameters": {"n": "10"}}`)
run Jupyter (`.ipynb`) and Databricks source notebooks (`.py`/`.sql` with
`# COMMAND ----------`; the extension may be omitted) as Python scripts
against Spark Connect. `%sql` cells run through `spark.sql` and are shown,
`%md` cells are skipped; `spark`, `display`, `dbutils.widgets.get`
(`base_parameters`, overridden by job parameters) and
`dbutils.notebook.exit` are available. `%sh`, `%pip`, `%run` and other
languages fail the task.

## Ingestion (Lakeflow Connect-style)

Managed, incremental loads into a table:

- `files`: new files from a folder or bucket (`csv`, `json`, `parquet`, ...),
  each file loaded once;
- `query`: rows from a table or `SELECT`, past a watermark column.

```json
{"name": "landing", "source": {"type": "files", "path": "s3://landing/events", "format": "json"},
 "destination": {"catalog": "main", "schema": "raw", "table": "events"}, "trigger_interval_seconds": 300}
```

API (`/api/2.0/ingestion`): create/list, get/delete, `{id}/run`,
`{id}/pause`, `{id}/resume`.

## Web UI

Cluster overview, workers (click one for its last 2000 log lines),
running and finished queries (click one for its
stages: progress bar, running and failed tasks, rows produced, physical plan
and error; running queries can be cancelled — `GET /api/ui/queries/{id}`,
`POST /api/ui/queries/{id}/cancel`), Spark Connect sessions (queries per
session, running and failed, last activity; cluster jobs are named
`connect <id>`, an opaque id of the session, not the client's session id), catalog browser,
jobs, pipelines and ingestion status. Grants are edited on each catalog,
schema, table and volume, and the Access tab lists every grant of a user or
group, with grant and revoke (`GET /api/2.1/unity-catalog/grants` lists all
grants). The Groups tab manages groups (`GET /api/2.1/unity-catalog/groups`,
`PATCH .../groups/{name}` with `add`/`remove` members, `DELETE`). For users with a principal, creating a table needs ownership of its schema or catalog or USE_CATALOG, USE_SCHEMA and CREATE_TABLE, and dropping it needs ownership of the table, schema or catalog; members
are users or other groups, and grants or ownership given to a group apply
to all its members, transitively. `account users` contains everyone. Owners are
changed in the Catalog tab (the Owner card) or with `PATCH` on
`catalogs/{name}`, `schemas/{full_name}`, `tables/{full_name}`,
`volumes/{full_name}` or `external-locations/{name}` with `{"owner": …}`;
the owner may be a group.

Row filters and column masks: in a table's page (Catalog tab), or with
`PATCH tables/{full_name}` and `{"row_filter": "<SQL>", "column_masks":
{"<column>": "<SQL>"}}` (an empty string clears). They are SQL expressions
over the table's columns where `current_user()` and
`is_account_group_member('group')` refer to the reader (other functions: DataFusion built-ins; a reader's own temporary functions are never used); they apply to every
reader authenticated as a user (Spark Connect user tokens or
`SPARK_RUST_UC_PRINCIPAL`), including the owner, and the query's own
predicates only see masked values. Reading the table's files directly by
path bypasses the catalog, so keep table storage out of users' reach. The Locations tab lists, creates and
deletes external locations and edits their owner and grants.

### Users, profiles and access

Users sign in with a personal access token: the Users tab (or
`POST /api/2.1/unity-catalog/users/{name}/token`) creates a user or rotates
its token; the token is shown once and only its SHA-256 is stored.
`GET .../users/me` shows who you are and your groups. Each user has a
profile, chosen in the Users tab or with `PATCH .../users/{name}` and
`{"profile": "admin" | "writer" | "reader" | "custom"}`:

| Profile | What it is | Spark Connect session |
|---|---|---|
| `admin` | the user's administrator flag | unrestricted: UDFs, file paths, artifacts, every config |
| `writer` | member of the `writers` group | restricted |
| `reader` | member of the `readers` group | restricted |
| `custom` | only the grants and groups you give it | restricted |

A new metastore creates `readers` (USE_CATALOG, USE_SCHEMA, SELECT on
catalog `main`) and `writers` (the same plus MODIFY); change their grants in
the Access tab like any group's. Everything is still decided by grants,
ownership, row filters and column masks; profiles only set the group and
the administrator flag.

Restricted sessions run no user code and touch nothing but Unity Catalog
tables:

- relations: SQL, `spark.table`/`read.table`, and relational DataFrame
  operations (select, filter, join, aggregate, window, sort, union,
  `createDataFrame`, `range`, local temporary views with plain names (not global or qualified ones), `describe`/`summary`, …);
  no `mapInPandas`/`applyInPandas`/`cogroup`, ML, file reads or cached
  artifacts;
- SQL: exactly one query, or one `INSERT INTO`/`INSERT OVERWRITE` into a
  table (parsed, not keyword-matched); no DDL, `SET`, `ADD JAR`,
  `INSERT … DIRECTORY`, `SELECT … INTO` or multiple statements;
- every plan: scans only of Unity Catalog tables (or rows already in
  memory, such as `createDataFrame`), writes only into Unity Catalog tables,
  only the built-in functions the session started with (no Python, JVM or
  other user-defined functions), no `COPY`, DDL or statements;
- writes: `INSERT`, `insertInto`, `saveAsTable` (append/overwrite) and
  `writeTo(...).append()` into existing `catalog.schema.table` tables (MODIFY
  required); no paths, path options or new tables;
- configs: only `spark.sql.session.timeZone`, `spark.sql.ansi.enabled`,
  `spark.sql.shuffle.partitions`, `spark.sql.caseSensitive`,
  `spark.sql.execution.arrow.pyspark.enabled` and
  `spark.sql.repl.eagerEval.*`; no artifacts.

Refusals are `[INSUFFICIENT_PERMISSIONS]` errors. Anything beyond this
(UDFs, files, new tables) is for administrators, or for administrators'
pipelines and jobs.

The Spark Connect server accepts user tokens when `SPARK_RUST_UC_URL` (or
`SPARK_RUST_UC_DIR`) is set, besides `SPARK_RUST_TOKEN`
(`sc://host:15002/;token=srpat-…`); sessions of different users are kept
apart. Tokens are checked against Unity Catalog at most every 30 seconds, so
a rotated or deleted token, or a profile change, can take up to 30 seconds
to apply (a profile change applies to new sessions). In the UI and REST
APIs, users who are not administrators can only call `users/me`. The
platform token (`--token`) is always an administrator; without one, only
loopback is served and callers without a bearer are administrators.

DataFrame writes into Unity Catalog tables (`insertInto`, `saveAsTable`,
`writeTo`) work for every session; they run as SQL, so grants and the
table's policies apply.
