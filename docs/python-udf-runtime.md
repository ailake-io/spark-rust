# Spark Connect scalar Python UDF worker

The Rust Connect server now has an initial worker path for inline scalar
`PythonUDF` expressions. It runs the callable in a local CPython subprocess;
the execution engine, plan translation, and data movement remain in Rust. This
path does not use the JVM bridge.

## Supported slice

- Spark Connect `SQL_BATCHED_UDF` (`eval_type = 100`), including zero-argument
  callables.
- Spark Connect `SQL_SCALAR_PANDAS_UDF` (`eval_type = 200`) over bounded Arrow
  batches. Each input argument is delivered as a pandas `Series`; the callable
  must return a `Series` with the same row count. This path requires PyArrow and
  pandas in the selected Python environment and currently rejects zero-argument
  Pandas UDFs.
- Boolean, integer, floating-point, and string inputs and outputs, with SQL
  `NULL` values passed to the Python function as `None`.
- `DecimalType` values use exact decimal strings across the worker boundary and
  arrive in Python as `decimal.Decimal`; UDF results must also be finite
  `decimal.Decimal` values or `None`. Values with more fractional digits than
  the declared SQL scale are rescaled with Spark's `ROUND_HALF_UP` behavior;
  results exceeding the declared precision fail with an execution error.
- `BinaryType` values arrive as Python `bytes`; the UDF may return `bytes`,
  `bytearray`, or `None`. Bytes travel in a JSON-safe hexadecimal marker, with
  a 32 MiB limit per binary value and the existing 64 MiB limit per batch.
  Binary values also work recursively inside supported arrays, structs, and
  maps.
- `DateType` values arrive as `datetime.date` and UDF results must be a
  `datetime.date` or `None`. The worker uses ISO dates in its JSON marker and
  converts to/from Arrow `Date32`; the Python date range (years 1–9999) bounds
  values that can cross the worker boundary. Nested dates work inside the
  supported arrays, structs, and maps.
- `TimestampType` values arrive as naive `datetime.datetime` values on a UTC
  timeline; timestamp-without-time-zone values retain their naive wall-clock
  fields. Results may be naive or UTC-aware datetimes. Non-UTC time zones are
  rejected because the local worker does not receive Spark's session-time-zone
  conversion context. Arrow second/millisecond/microsecond/nanosecond units are
  converted explicitly; sub-microsecond input or output that cannot be exactly
  represented at the declared unit fails instead of losing precision.
- `TimeType` values arrive as timezone-free `datetime.time` values. Results
  must also be timezone-free `datetime.time` values or `None`; Arrow Time32
  seconds/milliseconds and Time64 microseconds/nanoseconds are converted
  exactly. Sub-microsecond input and output that is not exact at the declared
  unit fail. Values are constrained to one day and also work inside supported
  arrays, structs, and maps.
- `DayTimeIntervalType` values use Python `datetime.timedelta`, matching
  Spark 4.3's `toInternal`/`fromInternal` conversion in microseconds. Arrow's
  `IntervalDayTime` representation stores milliseconds, so returned timedeltas
  with sub-millisecond precision fail rather than being rounded. The interval
  conversion also works recursively in supported arrays, structs, and maps.
- `YearMonthIntervalType` uses a signed integer month count, including in
  supported nested values, but only when the inherited environment has
  `PYSPARK_YM_INTERVAL_LEGACY=1`. Rust rejects schemas containing this interval
  in inputs or outputs without that setting; the CPython worker also checks
  returned schemas and marked input values. This matches Spark's legacy
  raw-integer mode. Spark 4.3's default `toInternal` and `fromInternal` helpers
  raise `PySparkNotImplementedError`, so default PySpark conversion parity is
  unavailable.
- Nested arrays are passed as Python lists; structs are passed as `pyspark.sql.Row`
  values and accept tuple/list/mapping results; maps are passed and returned as
  Python dictionaries with primitive scalar keys. Nested values are converted
  recursively through JSON markers.
- Nested schemas are limited to depth 64 and each nested container to one million
  items. Serialized input and output batches are limited to 64 MiB each.
- UDF determinism is carried to DataFusion as immutable or volatile.
- `SPARK_RUST_PYTHON_EXECUTABLE` can select the local Python executable; the
  worker checks that its major/minor version matches the Connect client's
  `python_ver`.

## Runtime requirements and gaps

The selected Python environment must include `cloudpickle`, because Spark
Connect sends `cloudpickle.dumps((func, output_type))`. Struct-valued inputs or
outputs also import `pyspark.sql.Row`; install a compatible PySpark package for
those cases. Eval types 101 and 200 require PyArrow, and eval type 200 also
requires pandas. The repository provides a project-local virtual environment
setup that installs the declared worker dependencies without changing the
system Python:

```sh
./tools/setup_connect_python.sh [python-interpreter]
```

The script creates `.venv/connect-worker-MAJOR.MINOR` for the selected
interpreter, installs `crates/engine-connect/python-requirements.txt`, and prints
the interpreter path. Use that path for tests and keep the worker version
matched to the PySpark client:

```sh
SPARK_RUST_PYTHON_EXECUTABLE="$PWD/.venv/connect-worker-3.14/bin/python" \
  cargo test -p engine-connect --test native_connect_python_udf
```

Replace `3.14` with the version printed by the setup script. The equivalent
manual setup is `python -m venv .venv/connect-worker-MAJOR.MINOR` followed by
`<venv>/bin/python -m pip install -r crates/engine-connect/python-requirements.txt`.

All local workers redirect Python stdout and native writes to file descriptor
1 to stderr while importing dependencies, deserializing `cloudpickle`, and
running callbacks. This keeps diagnostics out of JSON and Arrow IPC responses.

Eval type 100 transports supported values as JSON. Eval type 101 transports
Arrow IPC batches and requires `pyarrow`; it calls the Python function once per
row and supports primitive values plus nested `List`, `LargeList`,
`FixedSizeList`, and `Struct` values. Nested `Map` values are supported when
their keys use a simple hashable scalar type (boolean, integer, decimal, date,
binary, string, or UTC/NTZ timestamp); Python receives structs as `Row` and
maps as dictionaries, and map outputs are rebuilt from key/value pairs using
the declared Arrow schema. Eval type 200 converts Arrow columns to pandas
Series, executes once per sub-batch, converts the returned Series back to the
declared Arrow type, and checks its row count. Input nested values for eval type
101 are converted recursively from `as_py()` values; outputs are normalized
before `pa.array(..., type=...)`, then the returned IPC schema is checked
against the declared output schema. Sub-batches are limited to 10,000 rows and
64 MiB, nested schema depth to 64, and each nested container to one million
items. Unsupported leaf types and complex map keys fail during planning. No
path yet supports calendar intervals, list-view arrays, or user-shipped
`additional_includes`; workers also do not persist across batches.
`GroupedData.applyInPandas` and `GroupedData.applyInArrow`, plus DataFrame
`mapInArrow`/`mapInPandas`, run through the separate local paths below. Grouped
cogroup, scalar iterator, and other Arrow table UDF eval types remain
unsupported. Python UDF execution is still a partial, local feature, not full
Spark Python worker parity.

The Connect payload and Python-side pickle construction follow Spark 4.3.0's
[`PythonUDF` proto](https://github.com/apache/spark/blob/v4.3.0/connector/connect/common/src/main/protobuf/spark/connect/expressions.proto),
[`connect/expressions.py`](https://github.com/apache/spark/blob/v4.3.0/python/pyspark/sql/connect/expressions.py),
and [`connect/udf.py`](https://github.com/apache/spark/blob/v4.3.0/python/pyspark/sql/connect/udf.py).

## MapPartitions Python iterators

Spark Connect `MapPartitions` now has a local native path for
`DataFrame.mapInPandas` (eval type 205) and `DataFrame.mapInArrow` (eval type
207). Rust owns the relation plan and Arrow IPC transport; a CPython subprocess
executes one iterator per local partition. The output StructType can contain
multiple columns and any number of rows. Input/output are bounded to 1,000,000
rows, 100,000 batches, and 128 MiB per relation; each partition is also bounded
to 1,000,000 rows and 128 MiB.

The worker needs `cloudpickle` and PyArrow, plus pandas for `mapInPandas` and
`applyInPandas`. Integration tests execute successful callbacks for
`mapInArrow`, `mapInPandas`, and grouped `applyInPandas`, including Arrow/Pandas
output conversion and NULL grouping keys. Grouped `applyInArrow` supports eval
type 209 for a `pyarrow.Table` callback and eval type 215 for an iterator of
`pyarrow.RecordBatch`; two-argument callbacks receive Arrow scalar keys. Input
and output remain bounded by the local GroupMap limits. Barrier execution,
ResourceProfile, `additional_includes`, stateful grouping, sorting expressions,
and distributed scheduling remain unsupported. Run the worker integration
tests after installing the requirements above with `CARGO_BUILD_JOBS=1 cargo
test -p engine-connect --test native_connect_map_partitions --test
native_connect_group_map --test native_connect_cogroup_map`.

Spark Connect `CoGroupMap` also has a native `PandasCogroupedOps.applyInPandas`
path for eval type 206. Rust evaluates both grouping expressions, groups NULL
keys consistently, and performs a full outer cogroup so a callback also runs
when a key exists on only one input. The bounded local pandas worker accepts
the Spark 4.3 callback forms `(left, right)` and `(key_tuple, left, right)` and
checks each returned DataFrame against the declared StructType. Per-side input,
group count, callback output, and Arrow IPC are bounded by local limits; this is
single-process execution and does not provide Spark's distributed shuffle.
`PandasCogroupedOps.applyInArrow` (eval type 210) now runs PyArrow Table callbacks in the same bounded local CoGroupMap worker. Both callbacks with `(left, right)` and `(key, left, right)` are supported; the optional key is a tuple of `pyarrow.Scalar` values, matching [the Spark 4.3.0 API contract](https://spark.apache.org/docs/4.3.0/api/python/reference/pyspark.sql/api/pyspark.sql.PandasCogroupedOps.applyInArrow.html). Output column names are checked and Arrow performs safe casts to the declared StructType. Distributed shuffle/scheduling and `additional_includes` remain unsupported.
