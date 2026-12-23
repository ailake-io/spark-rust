"""RDD API for Spark Connect clients of spark-rust.

Spark Connect has no SparkContext or RDD. This module adds the common part
of that API on top of DataFrames: every RDD is a DataFrame with one binary
column of pickled Python objects. Transformations use mapInPandas; the native
backend currently materializes bounded partitions and runs CPython callbacks
locally, without the full distributed Spark Python task lifecycle.

    import spark_rust_rdd
    spark_rust_rdd.install()          # adds spark.sparkContext and df.rdd
    sc = spark.sparkContext
    sc.parallelize(range(10), 4).map(lambda x: x * x).filter(lambda x: x % 2).sum()

Covered: parallelize, range, textFile, wholeTextFiles, emptyRDD, union,
broadcast, accumulator; map, flatMap, filter, mapPartitionsWithIndex, glom,
partitionBy, distinct, union, cartesian, zipWithIndex, keyBy,
keys, values, mapValues,
flatMapValues, reduceByKey, groupByKey, aggregateByKey, foldByKey,
combineByKey, countByKey, countByValue, sortBy, sortByKey, join,
leftOuterJoin, rightOuterJoin, fullOuterJoin, cogroup, subtractByKey,
subtract, intersection, repartition, coalesce, collect, collectAsMap,
count, take, first, top, takeOrdered, reduce, fold, aggregate, sum, min,
max, mean, isEmpty, foreach, foreachPartition, toDF, saveAsTextFile,
cache/persist/unpersist with memory and local disk storage through the Connect session
cache, getStorageLevel, getNumPartitions.

Checkpointing: checkpoint/localCheckpoint register a lazy checkpoint in the
Connect session; durable paths are server-local and configured through
SparkContext.setCheckpointDir or SPARK_RUST_CHECKPOINT_DIR. Descendants rebuild
their plans after an ancestor is checkpointed.

Not covered: Hadoop input/output formats. Partition IDs
are assigned by the Rust Connect executor when it materializes each partition.
Partition counts exposed by supported Connect plan nodes are read without
executing the data; the native server also answers a private AnalyzePlan
metadata request for other physical plans. A server without that extension
causes `getNumPartitions()` to raise `NotImplementedError` instead of running
the query.
`partitionBy(n, func)` keeps
keys with the same func(key) % n together in one partition. sortBy is a
distributed range sort, as in Spark: one sampling pass, then each range is
sorted on a worker. `zipWithIndex()` counts rows per partition, collects only
those counts on the driver, computes prefix offsets, and indexes each
partition locally. As with Spark's two-pass implementation, the source must
produce consistent partition contents across the count and indexing actions.

Accumulator updates made on the workers travel with the data and are
applied when an RDD action (collect, count, reduce, foreach, ...) finishes;
take/first/isEmpty scan partition prefixes and apply their updates. toDF
and saveAsTextFile deliver updates in the tested subsets (toDF schema inference
may apply a prefix). Cartesian transports updates from both parents, while
parent re-evaluation counts can differ from Spark. New update events are deduplicated when cached data is reread;
legacy checkpoint rows without event IDs cannot provide that guarantee.
Task retry/speculation semantics are not fully reproduced.
"""

import heapq
import itertools
import operator
import pickle

from pyspark import cloudpickle

_SCHEMA = "v binary"

# Rows whose bytes start with this marker carry accumulator updates instead
# of a value (pickles start with \x80, never \x00).
_ACC = b"\x00ACC"

_BATCH_ROWS = 8192


def _dumps(value):
    return cloudpickle.dumps(value)


# Pickled values only travel between this client and its Python workers,
# which already run code shipped through the server. Values coming back to
# the client never go through pickle (see _to_safe) unless install() was
# called with trust_server=True.
def _loads(data):
    return pickle.loads(data)


_TRUST_SERVER = False


def _to_safe(value):
    """`value` as plain JSON data with type tags; runs on the workers."""
    import base64
    import datetime
    import decimal

    from pyspark.sql import Row

    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, Row):
        names = value.__fields__ if hasattr(value, "__fields__") else None
        return {"$row": names, "v": [_to_safe(x) for x in value]}
    if isinstance(value, tuple):
        return {"$t": [_to_safe(x) for x in value]}
    if isinstance(value, list):
        return [_to_safe(x) for x in value]
    if isinstance(value, dict):
        return {"$d": [[_to_safe(k), _to_safe(v)] for k, v in value.items()]}
    if isinstance(value, (set, frozenset)):
        return {"$s": [_to_safe(x) for x in value]}
    if isinstance(value, (bytes, bytearray)):
        return {"$b": base64.b64encode(bytes(value)).decode()}
    if isinstance(value, decimal.Decimal):
        return {"$dec": str(value)}
    if isinstance(value, datetime.datetime):
        return {"$ts": value.isoformat()}
    if isinstance(value, datetime.date):
        return {"$date": value.isoformat()}
    raise TypeError(
        f"an RDD value of type {type(value).__name__} cannot be returned to the client "
        "safely: map it to built-in types first, or call "
        "spark_rust_rdd.install(trust_server=True) if you trust the server"
    )


def _from_safe(value):
    """Inverse of _to_safe; builds only built-in types and Row."""
    import base64
    import datetime
    import decimal

    from pyspark.sql import Row

    if isinstance(value, list):
        return [_from_safe(x) for x in value]
    if not isinstance(value, dict):
        return value

    if "$row" in value:
        items = [_from_safe(x) for x in value["v"]]
        return Row(*value["$row"])(*items) if value["$row"] is not None else Row(*items)
    if "$t" in value:
        return tuple(_from_safe(x) for x in value["$t"])
    if "$d" in value:
        return {_from_safe(k): _from_safe(v) for k, v in value["$d"]}
    if "$s" in value:
        return {_from_safe(x) for x in value["$s"]}
    if "$b" in value:
        return base64.b64decode(value["$b"])
    if "$dec" in value:
        return decimal.Decimal(value["$dec"])
    if "$ts" in value:
        return datetime.datetime.fromisoformat(value["$ts"])
    if "$date" in value:
        return datetime.date.fromisoformat(value["$date"])
    raise ValueError(f"unexpected value from the server: {value!r}")


_PARTITION_PRESERVING_RELATIONS = {
    "drop",
    "filter",
    "hint",
    "map_partitions",
    "project",
    "sample",
    "subquery_alias",
    "to_df",
    "with_columns",
    "with_columns_renamed",
}


_PARTITION_COUNT_EXPLAIN_MODE = 99
_PARTITION_COUNT_EXPLAIN_PREFIX = "SPARK_RUST_PARTITION_COUNT="
_EAGER_PYTHON_RELATIONS = {
    "apply_in_pandas_with_state",
    "co_group_map",
    "common_inline_user_defined_data_source",
    "common_inline_user_defined_table_function",
    "group_map",
    "map_partitions",
}


def _known_dataframe_partition_count(df):
    """Return partition metadata available from the unresolved Connect plan."""
    try:
        client = df.sparkSession.client
        plan = df._plan.to_proto(client)
        known_count = _known_relation_partition_count(plan.root)
        if known_count is not None:
            return known_count
        if _contains_eager_python_relation(plan.root):
            return None
        return _remote_dataframe_partition_count(client, plan)
    except (AttributeError, TypeError, ValueError):
        # Unknown plans and clients without this Connect plan shape retain no guess.
        return None


def _contains_eager_python_relation(relation):
    relation_type = relation.WhichOneof("rel_type")
    if relation_type in _EAGER_PYTHON_RELATIONS:
        return True
    if relation_type is None:
        return False
    payload = getattr(relation, relation_type)
    for field in payload.DESCRIPTOR.fields:
        if not field.message_type or field.message_type.name != "Relation":
            continue
        children = getattr(payload, field.name)
        if field.is_repeated:
            if any(_contains_eager_python_relation(child) for child in children):
                return True
        elif children is not None and _contains_eager_python_relation(children):
            return True
    return False


def _remote_dataframe_partition_count(client, plan):
    """Ask the native server to plan partition metadata without executing rows."""
    if not all(
        hasattr(client, name)
        for name in ("_analyze_plan_request_with_metadata", "_stub", "_builder")
    ):
        return None

    request = client._analyze_plan_request_with_metadata()
    request.explain.plan.CopyFrom(plan)
    request.explain.explain_mode = _PARTITION_COUNT_EXPLAIN_MODE
    try:
        response = client._stub.AnalyzePlan(
            request,
            metadata=client._builder.metadata(),
            timeout=client._rpc_deadlines.analyze_plan,
        )
    except Exception as error:
        # Spark 4.3.0 servers do not know this private spark-rust ExplainMode.
        try:
            import grpc

            status = error.code()
            details = error.details().lower()
        except (AttributeError, TypeError):
            raise
        if status in (grpc.StatusCode.INVALID_ARGUMENT, grpc.StatusCode.UNIMPLEMENTED) and (
            "explain mode" in details or "enum" in details
        ):
            return None
        raise

    client._verify_response_integrity(response)
    if not response.HasField("explain"):
        return None
    result = response.explain.explain_string
    if not result.startswith(_PARTITION_COUNT_EXPLAIN_PREFIX):
        return None
    try:
        return int(result[len(_PARTITION_COUNT_EXPLAIN_PREFIX) :])
    except ValueError:
        return None


def _known_relation_partition_count(relation):
    """Inspect a relation already serialized by the PySpark Connect client."""
    relation_type = relation.WhichOneof("rel_type")
    if relation_type == "range":
        return relation.range.num_partitions or 1
    if relation_type == "repartition":
        count = int(relation.repartition.num_partitions)
        if relation.repartition.shuffle:
            return count
        child_count = _known_relation_partition_count(relation.repartition.input)
        return min(child_count, count) if child_count is not None else None
    if relation_type in _PARTITION_PRESERVING_RELATIONS:
        return _known_relation_partition_count(getattr(relation, relation_type).input)
    return None


def _encode_batches(batches):
    import json

    import pandas as pd

    def encode(b):
        if b[:4] == _ACC:
            return _update_json(b)
        return json.dumps(_to_safe(_loads(b)))

    for batch in batches:
        yield pd.DataFrame({"v": [encode(b) for b in batch["v"]]})


def _values(batches, sink, column="v"):
    """The values of a partition; accumulator rows go to `sink` instead."""
    for batch in batches:
        for b in batch[column]:
            if b[:4] == _ACC:
                sink.append(b)
            else:
                yield _loads(b)


def _chunks(rows, names):
    """Rows (tuples) as pandas DataFrames of at most _BATCH_ROWS rows."""
    import pandas as pd

    buf = []
    for row in rows:
        buf.append(row)
        if len(buf) >= _BATCH_ROWS:
            yield pd.DataFrame(buf, columns=names)
            buf = []
    if buf:
        yield pd.DataFrame(buf, columns=names)


def _portable_hash(value):
    """Same on every worker (Python's str hash is salted per process)."""
    import zlib

    if value is None:
        return 0
    if isinstance(value, (bool, int)):
        return int(value) & 0x7FFFFFFF
    if isinstance(value, str):
        return zlib.crc32(value.encode())
    if isinstance(value, (bytes, bytearray)):
        return zlib.crc32(bytes(value))
    if isinstance(value, tuple):
        h = 0x345678
        for item in value:
            h = (h * 1000003 ^ _portable_hash(item)) & 0x7FFFFFFF
        return h
    return hash(value) & 0x7FFFFFFF


# -- accumulators ---------------------------------------------------------

def _acc_registry():
    """Pending worker-side updates: {id: (param, value)}. Kept on `sys` so
    every by-value copy of this module in a worker shares it."""
    import sys

    return sys.__dict__.setdefault("_spark_rust_rdd_accumulators", {})


def _drain(sink):
    """Move this worker's pending accumulator updates into `sink`."""
    registry = _acc_registry()
    if registry:
        deltas = {aid: value for aid, (_, value) in registry.items()}
        registry.clear()
        import uuid

        sink.append(_ACC + _dumps((uuid.uuid4().hex, deltas)))


def _update_payload(data):
    payload = _loads(data[4:])
    # Old cached/checkpointed rows carried only a delta dictionary.
    return payload if isinstance(payload, tuple) else (None, payload)


def _update_json(data):
    import json
    event, deltas = _update_payload(data)
    if _TRUST_SERVER:
        import base64
        return json.dumps({"$acc": [], "$acc_event": event, "$acc_pickle": base64.b64encode(data).decode("ascii")})
    return json.dumps({"$acc": [[aid, _to_safe(delta)] for aid, delta in deltas.items()], "$acc_event": event})


def _control_frame(sink, names, when="end"):
    import pandas as pd
    frame = pd.DataFrame(columns=names)
    import json
    controls = []
    for data in sink:
        value = json.loads(_update_json(data))
        value["$acc_when"] = when
        controls.append(json.dumps(value))
    frame.attrs["_spark_rust_rdd_updates"] = controls
    return frame


class AccumulatorParam:
    def zero(self, value):
        raise NotImplementedError

    def addInPlace(self, value1, value2):
        raise NotImplementedError


class _AddingParam(AccumulatorParam):
    def zero(self, value):
        return type(value)(0)

    def addInPlace(self, value1, value2):
        return value1 + value2


_DRIVER_ACCUMULATORS = {}


def _driver_accumulator_lock():
    # Keep the lock out of cloudpickle globals shipped with Accumulator.
    import sys
    import threading
    name = "_spark_rust_rdd_driver_accumulator_lock"
    lock = sys.__dict__.get(name)
    if lock is None:
        lock = sys.__dict__.setdefault(name, threading.RLock())
    return lock


class Accumulator:
    """`sc.accumulator(value)`: workers add, the driver reads `.value`."""

    def __init__(self, aid, value, accum_param, driver=True):
        self.aid = aid
        self._value = value
        self.accum_param = accum_param
        self._driver = driver
        self._applied_events = set()

    def __reduce__(self):
        return (_worker_accumulator, (self.aid, self.accum_param.zero(self._value), self.accum_param))

    @property
    def value(self):
        if not self._driver:
            raise RuntimeError("Accumulator.value cannot be accessed inside tasks")
        return self._value

    @value.setter
    def value(self, value):
        if not self._driver:
            raise RuntimeError("Accumulator.value cannot be accessed inside tasks")
        self._value = value

    def add(self, term):
        if self._driver:
            with _driver_accumulator_lock():
                self._value = self.accum_param.addInPlace(self._value, term)
            return
        registry = _acc_registry()
        current = registry[self.aid][1] if self.aid in registry else self.accum_param.zero(self._value)
        registry[self.aid] = (self.accum_param, self.accum_param.addInPlace(current, term))

    def __iadd__(self, term):
        self.add(term)
        return self

    def __str__(self):
        return str(self._value)

    def __repr__(self):
        return f"Accumulator<id={self.aid}, value={self._value}>"


def _worker_accumulator(aid, zero, accum_param):
    return Accumulator(aid, zero, accum_param, driver=False)


class _Updates:
    """Accumulator updates read back by an action."""

    def __init__(self, deltas, event=None):
        self.deltas = deltas
        self.event = event

    def apply(self):
        with _driver_accumulator_lock():
            for aid, delta in self.deltas.items():
                acc = _DRIVER_ACCUMULATORS.get(aid)
                if acc is not None and (self.event is None or self.event not in acc._applied_events):
                    acc._value = acc.accum_param.addInPlace(acc._value, delta)
                    if self.event is not None:
                        acc._applied_events.add(self.event)


def _safe_client_value(data):
    import json
    value = json.loads(data)
    if isinstance(value, dict) and "$acc_pickle" in value:
        if not _TRUST_SERVER:
            raise ValueError("pickled accumulator controls require install(trust_server=True)")
        import base64
        event, deltas = _update_payload(base64.b64decode(value["$acc_pickle"], validate=True))
        return _Updates(deltas, event)
    if isinstance(value, dict) and "$acc" in value:
        return _Updates({aid: _from_safe(delta) for aid, delta in value["$acc"]}, value.get("$acc_event"))
    return _from_safe(value)


def _install_accumulator_metrics():
    from functools import wraps
    from pyspark.sql.connect.client import SparkConnectClient
    name = "_execute_and_fetch_as_iterator"
    original = getattr(SparkConnectClient, name)
    if getattr(original, "_spark_rust_accumulator_metrics", False):
        return

    @wraps(original)
    def execute(client, *args, **kwargs):
        pending = []
        for response in original(client, *args, **kwargs):
            if getattr(response, "name", None) == "__spark_rust_rdd_accumulators_v1__":
                for metric in response.metrics:
                    if not metric.HasField("string"):
                        raise ValueError("invalid RDD accumulator metric type")
                    update = _safe_client_value(metric.string)
                    if not isinstance(update, _Updates):
                        raise ValueError("invalid RDD accumulator metric payload")
                    pending.append(update)
            else:
                yield response
        # A failed or partially consumed response stream never commits updates.
        for update in pending:
            update.apply()

    execute._spark_rust_accumulator_metrics = True
    setattr(SparkConnectClient, name, execute)


class Broadcast:
    """A value snapshot shipped in closures, without an executor cache service.

    The driver loads its own copy lazily. Mutating that copy never changes the
    snapshot transported to subsequent workers. unpersist permits later reuse;
    destroy prevents further transport and releases the original snapshot.
    """

    def __init__(self, value):
        try:
            self._snapshot = pickle.dumps(value, protocol=pickle.HIGHEST_PROTOCOL)
        except pickle.PickleError:
            raise
        except Exception as error:
            raise pickle.PicklingError(
                f"Could not serialize broadcast: {type(error).__name__}: {error}"
            ) from error
        self._driver = True
        self._destroyed = False

    @property
    def value(self):
        if not hasattr(self, "_value"):
            if self._destroyed:
                # Spark deletes the backing file on destroy. A value already
                # loaded on the driver remains cached; a cold read fails.
                raise FileNotFoundError("broadcast data has been destroyed")
            self._value = _loads(self._snapshot)
        return self._value

    def _require_driver(self, operation):
        if not self._driver or self._destroyed:
            from pyspark.errors import PySparkRuntimeError

            raise PySparkRuntimeError(
                errorClass="INVALID_BROADCAST_OPERATION",
                messageParameters={"operation": operation},
            )

    def unpersist(self, blocking=False):
        self._require_driver("unpersisted")
        # Every closure carries the snapshot again, so this backend has no
        # shared executor copies to evict or wait for. Keep the driver cache.

    def destroy(self, blocking=False):
        self._require_driver("destroyed")
        self._destroyed = True
        self._snapshot = None

    def __reduce__(self):
        self._require_driver("serialized")
        return _broadcast_from_snapshot, (self._snapshot,)


def _broadcast_from_snapshot(snapshot):
    broadcast = Broadcast.__new__(Broadcast)
    broadcast._snapshot = snapshot
    broadcast._driver = False
    broadcast._destroyed = False
    return broadcast


class RDD:
    def __init__(self, df, sc, partition_count=None, *, parents=(), builder=None):
        self._frame = df
        self.context = sc
        self._partition_count = partition_count
        self._parents = parents
        self._builder = builder
        self._resolved_parents = None
        self._revision = 0
        self._checkpoint_relation_id = None
        self._local_checkpoint = False
        self._partition_map = None
        self._partition_parent = None
        self._persisted = False

    def _lineage_token(self):
        return (self._revision, tuple(parent._lineage_token() for parent in self._parents))

    @property
    def _df(self):
        if self._builder is not None:
            token = tuple(parent._lineage_token() for parent in self._parents)
            if self._frame is None or token != self._resolved_parents:
                self._frame = self._builder()
                self._resolved_parents = token
        return self._frame

    def _derived(self, builder, partition_count=None, other=None):
        parents = (self,) if other is None else (self, other)
        return RDD(None, self.context, partition_count, parents=parents, builder=builder)

    def _mark_checkpoint(self, local):
        if self._checkpoint_relation_id is not None:
            return
        frame = self._df
        checkpoint = frame.localCheckpoint(eager=False) if local else frame.checkpoint(eager=False)
        self._frame = checkpoint
        self._checkpoint_relation_id = checkpoint._plan._relation_id
        self._local_checkpoint = local
        self._builder = None
        self._parents = ()
        self._revision += 1

    def checkpoint(self):
        """Mark for durable checkpoint on the next action, using the server directory."""
        self._mark_checkpoint(False)

    def localCheckpoint(self):
        """Mark for a session-local memory checkpoint on the next action."""
        self._mark_checkpoint(True)

    def isLocallyCheckpointed(self):
        return self._local_checkpoint

    def _checkpoint_status(self):
        import json
        if self._checkpoint_relation_id is None:
            return None
        key = f"spark.rust.checkpoint.{self._checkpoint_relation_id}.status"
        return json.loads(self.context._spark.conf.get(key))

    def isCheckpointed(self):
        status = self._checkpoint_status()
        return status is not None and status["materialized"]

    @property
    def is_checkpointed(self):
        return self.isCheckpointed()

    def getCheckpointFile(self):
        status = self._checkpoint_status()
        if status is None or not status["materialized"] or status["local"]:
            return None
        from urllib.parse import quote
        return "file://" + quote(status["path"], safe="/")

    # -- transformations --------------------------------------------------

    def mapPartitions(self, f, preservesPartitioning=False):
        if self._partition_count == 0:
            return self._derived(lambda: self._df, 0)

        def run(batches):
            sink = []

            def rows():
                for x in f(_values(batches, sink)):
                    yield (_dumps(x),)
                _drain(sink)
                for update in sink:
                    yield (update,)

            return _chunks(rows(), ["v"])

        result = self._derived(lambda: self._df.mapInPandas(run, _SCHEMA), self._partition_count)
        result._partition_parent = self
        result._partition_map = f
        return result

    def mapPartitionsWithIndex(self, f, preservesPartitioning=False):
        """Apply ``f(partition_id, iterator)`` once to each Connect partition."""
        import os

        def indexed(it):
            raw_partition_id = os.environ.get("SPARK_RUST_PARTITION_ID")
            if raw_partition_id is None:
                raise RuntimeError(
                    "mapPartitionsWithIndex requires a partition ID from the spark-rust Connect worker"
                )
            return f(int(raw_partition_id), it)

        return self.mapPartitions(indexed, preservesPartitioning)

    def map(self, f, preservesPartitioning=False):
        return self.mapPartitions(lambda it: map(f, it))

    def flatMap(self, f, preservesPartitioning=False):
        return self.mapPartitions(lambda it: itertools.chain.from_iterable(map(f, it)))

    def filter(self, f):
        return self.mapPartitions(lambda it: filter(f, it))

    def glom(self):
        return self.mapPartitions(lambda it: [list(it)])

    def keyBy(self, f):
        return self.map(lambda x: (f(x), x))

    def keys(self):
        return self.map(lambda kv: kv[0])

    def values(self):
        return self.map(lambda kv: kv[1])

    def mapValues(self, f):
        return self.map(lambda kv: (kv[0], f(kv[1])))

    def flatMapValues(self, f):
        return self.flatMap(lambda kv: ((kv[0], v) for v in f(kv[1])))

    def union(self, other):
        if self._partition_count == 0:
            return other
        if other._partition_count == 0:
            return self
        count = (
            self._partition_count + other._partition_count
            if self._partition_count is not None and other._partition_count is not None
            else None
        )
        return self._derived(lambda: self._df.unionAll(other._df), count, other)

    def repartition(self, numPartitions):
        return self._derived(lambda: self._df.repartition(numPartitions), numPartitions)

    def coalesce(self, numPartitions, shuffle=False):
        if self._partition_count == 0 and not shuffle:
            return self
        if shuffle:
            builder = lambda: self._df.repartition(numPartitions)
            count = numPartitions
        else:
            builder = lambda: self._df.coalesce(numPartitions)
            count = (
                min(self._partition_count, numPartitions)
                if self._partition_count is not None
                else None
            )
        return self._derived(builder, count)

    def cache(self):
        return self.persist()

    def persist(self, storageLevel=None):
        if storageLevel is None:
            from pyspark import StorageLevel

            storageLevel = StorageLevel.MEMORY_ONLY
        if storageLevel.useOffHeap or storageLevel.replication != 1:
            raise NotImplementedError(
                "the Spark Connect RDD cache supports on-heap data with replication=1"
            )
        self._df.persist(storageLevel=storageLevel)
        self._persisted = storageLevel.useMemory or storageLevel.useDisk
        return self

    def unpersist(self, blocking=False):
        self._df.unpersist(blocking=blocking)
        self._persisted = False
        return self

    def getStorageLevel(self):
        return self._df.storageLevel

    def partitionBy(self, numPartitions, partitionFunc=None):
        """Pairs with equal partitionFunc(key) % numPartitions end up in the
        same partition."""
        func = partitionFunc or _portable_hash

        def run(batches):
            sink = []

            def rows():
                for kv in _values(batches, sink):
                    yield (func(kv[0]) % numPartitions, _dumps(kv))
                for update in sink:
                    yield (0, update)

            return _chunks(rows(), ["p", "v"])

        return self._derived(lambda: self._df.mapInPandas(run, "p long, v binary").repartition(numPartitions, "p").select("v"), numPartitions)

    def _keyed(self):
        """(pickled key, pickled value) columns, for shuffles on the key;
        accumulator rows travel under the key _ACC."""

        def run(batches):
            sink = []

            def rows():
                for k, v in _values(batches, sink):
                    yield (_dumps(k), _dumps(v))
                for update in sink:
                    yield (_ACC, update)

            return _chunks(rows(), ["k", "v"])

        return self._df.mapInPandas(run, "k binary, v binary")

    def _grouped(self, reduce_values):
        """Group by key, then `reduce_values(key, values)` -> output pairs."""
        from pyspark.sql import functions as F


        def run(batches):
            def rows():
                for batch in batches:
                    for k, vs in zip(batch["k"], batch["vs"]):
                        if k == _ACC:
                            yield from ((v,) for v in vs)
                            continue
                        key = _loads(k)
                        for pair in reduce_values(key, [_loads(v) for v in vs]):
                            yield (_dumps(pair),)
                sink = []
                _drain(sink)
                yield from ((update,) for update in sink)

            return _chunks(rows(), ["v"])

        return self._derived(lambda: self._keyed().groupBy("k").agg(F.collect_list("v").alias("vs")).mapInPandas(run, _SCHEMA))

    def groupByKey(self, numPartitions=None, partitionFunc=None):
        return self._grouped(lambda k, vs: [(k, vs)])

    def reduceByKey(self, func, numPartitions=None, partitionFunc=None):
        import functools

        return self._grouped(lambda k, vs: [(k, functools.reduce(func, vs))])

    def combineByKey(self, createCombiner, mergeValue, mergeCombiners, numPartitions=None, partitionFunc=None):
        def combine(k, vs):
            acc = createCombiner(vs[0])
            for v in vs[1:]:
                acc = mergeValue(acc, v)
            return [(k, acc)]

        return self._grouped(combine)

    def aggregateByKey(self, zeroValue, seqFunc, combFunc, numPartitions=None, partitionFunc=None):
        import copy
        import functools

        return self._grouped(lambda k, vs: [(k, functools.reduce(seqFunc, vs, copy.deepcopy(zeroValue)))])

    def foldByKey(self, zeroValue, func, numPartitions=None, partitionFunc=None):
        return self.aggregateByKey(zeroValue, func, func)

    def distinct(self, numPartitions=None):
        return self.map(lambda x: (x, None)).reduceByKey(lambda a, b: a).keys()

    def cogroup(self, other, numPartitions=None):
        tagged = self.mapValues(lambda v: (0, v)).union(other.mapValues(lambda v: (1, v)))
        return tagged._grouped(
            lambda k, vs: [(k, ([v for t, v in vs if t == 0], [v for t, v in vs if t == 1]))]
        )

    def _join(self, other, keep_left, keep_right):
        def pairs(k, sides):
            left, right = sides
            if (not left and not keep_right) or (not right and not keep_left):
                return []
            return [(k, (a, b)) for a in left or [None] for b in right or [None]]

        return self.cogroup(other).flatMap(lambda kv: pairs(kv[0], kv[1]))

    def join(self, other, numPartitions=None):
        return self._join(other, False, False)

    def leftOuterJoin(self, other, numPartitions=None):
        return self._join(other, True, False)

    def rightOuterJoin(self, other, numPartitions=None):
        return self._join(other, False, True)

    def fullOuterJoin(self, other, numPartitions=None):
        return self._join(other, True, True)

    def subtractByKey(self, other, numPartitions=None):
        return self.cogroup(other).flatMap(
            lambda kv: [(kv[0], v) for v in kv[1][0]] if not kv[1][1] else []
        )

    def subtract(self, other, numPartitions=None):
        return self.map(lambda x: (x, None)).subtractByKey(other.map(lambda x: (x, None))).keys()

    def intersection(self, other):
        return (
            self.map(lambda x: (x, None))
            .cogroup(other.map(lambda x: (x, None)))
            .filter(lambda kv: kv[1][0] and kv[1][1])
            .keys()
        )

    def cartesian(self, other):
        return self._derived(
            lambda: self._df.withColumnRenamed("v", "a").crossJoin(other._df.withColumnRenamed("v", "b"))
                .mapInPandas(_cartesian_pairs, _SCHEMA),
            other=other,
        )

    def zipWithIndex(self):
        counts = self.mapPartitionsWithIndex(
            lambda partition_id, values: [(partition_id, sum(1 for _ in values))]
        ).collect()
        partition_count = self._partition_count
        if partition_count is None:
            partition_count = len(counts)
        by_partition = {}
        for partition_id, count in counts:
            if partition_id in by_partition:
                raise RuntimeError(f"Connect returned duplicate partition ID {partition_id}")
            by_partition[partition_id] = count
        expected_ids = set(range(partition_count))
        if set(by_partition) != expected_ids:
            raise RuntimeError(
                "Connect returned inconsistent partition IDs while computing zipWithIndex: "
                f"expected {sorted(expected_ids)}, got {sorted(by_partition)}"
            )
        offsets = {}
        offset = 0
        for partition_id in range(partition_count):
            offsets[partition_id] = offset
            offset += by_partition[partition_id]

        def add_partition_indices(partition_id, values):
            start = offsets[partition_id]
            return ((value, start + local_index) for local_index, value in enumerate(values))

        indexed = self.mapPartitionsWithIndex(add_partition_indices, preservesPartitioning=True)
        indexed._partition_count = partition_count
        return indexed

    def sortBy(self, keyfunc, ascending=True, numPartitions=None):
        """Range sort, as in Spark: sample keys in one pass, pick range
        bounds, send each element to its range, sort each range on a worker,
        then order by (range, position)."""
        import bisect

        n = numPartitions or self.context.defaultParallelism
        per_partition = 20 * n

        def sample(it):
            import random

            keys = []
            for i, x in enumerate(it):
                if i < per_partition:
                    keys.append(keyfunc(x))
                else:
                    j = random.randint(0, i)
                    if j < per_partition:
                        keys[j] = keyfunc(x)
            return keys

        keys = sorted(self.mapPartitions(sample).collect())
        if not keys:
            return self
        bounds = sorted({keys[len(keys) * i // n] for i in range(1, n)})
        ranges = len(bounds) + 1

        def tag(batches):
            sink = []

            def rows():
                for x in _values(batches, sink):
                    r = bisect.bisect_left(bounds, keyfunc(x))
                    yield (r if ascending else ranges - 1 - r, _dumps(x))
                for update in sink:
                    yield (-1, update)

            return _chunks(rows(), ["r", "v"])

        def sort_ranges(batches):
            groups = {}
            for batch in batches:
                for r, v in zip(batch["r"], batch["v"]):
                    groups.setdefault(int(r), []).append(v)

            def rows():
                for r, vs in groups.items():
                    if r < 0:
                        yield from ((r, 0, v) for v in vs)
                        continue
                    items = sorted(((_loads(v), v) for v in vs), key=lambda p: keyfunc(p[0]), reverse=not ascending)
                    yield from ((r, i, v) for i, (_, v) in enumerate(items))

            return _chunks(rows(), ["r", "i", "v"])

        def build():
            return (
                self._df.mapInPandas(tag, "r long, v binary")
                .repartition(ranges, "r")
                .mapInPandas(sort_ranges, "r long, i long, v binary")
                .orderBy("r", "i")
                .select("v")
            )
        return self._derived(build)

    def sortByKey(self, ascending=True, numPartitions=None, keyfunc=lambda x: x):
        return self.sortBy(lambda kv: keyfunc(kv[0]), ascending)

    # -- actions ----------------------------------------------------------

    def _for_client(self):
        return self._df if _TRUST_SERVER else self._df.mapInPandas(_encode_batches, "v string")

    @staticmethod
    def _client_value(data):
        if _TRUST_SERVER:
            if data[:4] == _ACC:
                event, deltas = _update_payload(data)
                return _Updates(deltas, event)
            return _loads(data)
        return _safe_client_value(data)

    def collect(self):
        out = []
        for r in self._for_client().collect():
            value = self._client_value(r.v)
            if isinstance(value, _Updates):
                value.apply()
            else:
                out.append(value)
        return out

    def collectWithJobGroup(self, groupId, description, interruptOnCancel=False):
        import warnings

        warnings.warn(
            "Deprecated in 3.1, Use pyspark.InheritableThread with the pinned thread mode enabled.",
            FutureWarning,
        )
        self.context.setJobGroup(groupId, description, interruptOnCancel)
        return self.collect()

    def getResourceProfile(self):
        return getattr(self, "_resource_profile", None)

    def withResources(self, profile):
        # Spark records the profile, then its local scheduler refuses
        # stage-level scheduling; this server runs as Spark local mode.
        self.has_resource_profile = True
        self._resource_profile = profile
        if profile.executorResources:
            message = (
                "ResourceProfiles are only supported on YARN and Kubernetes and Standalone "
                "with dynamic allocation enabled."
            )
        else:
            message = (
                "TaskResourceProfiles are only supported for Standalone, Yarn and Kubernetes "
                "cluster for now when dynamic allocation is disabled."
            )
        raise RuntimeError(f"org.apache.spark.SparkException: {message}")

    def toLocalIterator(self, prefetchPartitions=False):
        return iter(self.collect())

    def collectAsMap(self):
        return dict(self.collect())

    def count(self):
        return sum(self.mapPartitions(lambda it: [sum(1 for _ in it)]).collect())

    def isEmpty(self):
        return not self.take(1)

    def _take_partition_source(self):
        """Fuse narrow Python iterator transforms, stopping at materialized boundaries."""
        source = self
        functions = []
        while (source._partition_map is not None and not source._persisted
               and source._checkpoint_relation_id is None):
            functions.append(source._partition_map)
            source = source._partition_parent
        return source, tuple(reversed(functions))

    def _take_partition_batch(self, start, stop, limit):
        import os

        source, functions = self._take_partition_source()

        def run(batches):
            partition = int(os.environ["SPARK_RUST_PARTITION_ID"])
            if not start <= partition < stop:
                return
            sink = []
            raw_values = _values(batches, sink)
            values = raw_values
            for function in functions:
                values = iter(function(values))
            selected = list(itertools.islice(values, limit))
            # Release the bounded iterator before draining task updates, so
            # generator finalizers run just as they do at the end of Spark take.
            del values
            # Source batches have already been materialized. Drain their control
            # rows without evaluating the remainder of the fused user functions.
            for _ in raw_values:
                pass
            _drain(sink)
            yield from _chunks(
                itertools.chain([(_dumps((partition, selected)),)], ((update,) for update in sink)),
                ["v"],
            )

        return RDD(source._df.mapInPandas(run, _SCHEMA), self.context).collect()

    def take(self, num):
        # Match Spark's adaptive partition scan; accumulator deltas accompany
        # every scanned partition and are never truncated by a DataFrame limit.
        if num <= 0:
            return []
        total_parts = self.getNumPartitions()
        scanned = 0
        items = []
        while len(items) < num and scanned < total_parts:
            to_try = 1
            if scanned:
                if not items:
                    to_try = scanned * 4
                else:
                    to_try = int(1.5 * num * scanned / len(items)) - scanned
                    to_try = min(max(to_try, 1), scanned * 4)
            result = self._take_partition_batch(scanned, min(scanned + to_try, total_parts), num - len(items))
            for _, values in sorted(result):
                items.extend(values)
            scanned += to_try
        return items[:num]

    def first(self):
        rows = self.take(1)
        if not rows:
            raise ValueError("RDD is empty")
        return rows[0]

    def top(self, num, key=None):
        return heapq.nlargest(num, self.mapPartitions(lambda it: heapq.nlargest(num, it, key=key)).collect(), key=key)

    def takeOrdered(self, num, key=None):
        return heapq.nsmallest(num, self.mapPartitions(lambda it: heapq.nsmallest(num, it, key=key)).collect(), key=key)

    def reduce(self, f):
        import functools

        def partial(it):
            items = list(it)
            return [functools.reduce(f, items)] if items else []

        values = self.mapPartitions(partial).collect()
        if not values:
            raise ValueError("Can not reduce() empty RDD")
        return functools.reduce(f, values)

    def fold(self, zeroValue, op):
        import copy
        import functools

        partials = self.mapPartitions(lambda it: [functools.reduce(op, it, copy.deepcopy(zeroValue))]).collect()
        return functools.reduce(op, partials, zeroValue)

    def aggregate(self, zeroValue, seqOp, combOp):
        import copy
        import functools

        partials = self.mapPartitions(lambda it: [functools.reduce(seqOp, it, copy.deepcopy(zeroValue))]).collect()
        return functools.reduce(combOp, partials, zeroValue)

    def sum(self):
        return self.fold(0, operator.add)

    def max(self, key=None):
        return self.reduce(lambda a, b: max(a, b, key=key) if key else max(a, b))

    def min(self, key=None):
        return self.reduce(lambda a, b: min(a, b, key=key) if key else min(a, b))

    def mean(self):
        total, count = self.aggregate(
            (0, 0), lambda acc, x: (acc[0] + x, acc[1] + 1), lambda a, b: (a[0] + b[0], a[1] + b[1])
        )
        return total / count if count else float("nan")

    def countByKey(self):
        return dict(self.map(lambda kv: (kv[0], 1)).reduceByKey(operator.add).collect())

    def countByValue(self):
        return dict(self.map(lambda x: (x, 1)).reduceByKey(operator.add).collect())

    def foreach(self, f):
        self.mapPartitions(lambda it: [f(x) for x in it] and []).count()

    def foreachPartition(self, f):
        self.mapPartitions(lambda it: f(it) or []).count()

    def getNumPartitions(self):
        if self._partition_count is None:
            self._partition_count = _known_dataframe_partition_count(self._df)
        if self._partition_count is None:
            raise NotImplementedError(
                "the Spark Connect server did not expose partition-count metadata for this plan; "
                "getNumPartitions() will not execute the upstream RDD to guess it"
            )
        return self._partition_count

    def saveAsTextFile(self, path, compressionCodecClass=None):
        self.toTextDF().write.text(path)

    def toTextDF(self):
        def run(batches):
            upstream = []
            values = _values(batches, upstream)
            yield from _chunks(((str(x),) for x in values), ["value"])
            if upstream:
                yield _control_frame(upstream, ["value"], "start")
            terminal = []
            _drain(terminal)
            if terminal:
                yield _control_frame(terminal, ["value"])

        return self._df.mapInPandas(run, "value string")

    def toDF(self, schema=None, sampleRatio=None):
        """Rows, tuples or dicts as a DataFrame; the schema is inferred from
        the first element when not given."""
        spark = self.context._spark
        if schema is None or isinstance(schema, (list, tuple)):
            first = self.take(1)
            if not first:
                raise ValueError("can not infer schema from empty RDD")
            inferred = spark.createDataFrame(first, schema).schema
        elif isinstance(schema, str):
            inferred = spark._parse_ddl(schema)
        else:
            inferred = schema
        from pyspark.sql.types import StructType, StructField
        atomic = not isinstance(inferred, StructType)
        if atomic:
            inferred = StructType([StructField("value", inferred, True)])
        names = inferred.fieldNames()

        source, functions = self._take_partition_source()

        def run(batches):
            upstream = []
            raw_values = _values(batches, upstream)
            values = raw_values
            for function in functions:
                values = iter(function(values))

            def rows():
                for item in values:
                    if atomic:
                        yield [item]
                    elif isinstance(item, dict):
                        yield [item.get(n) for n in names]
                    elif isinstance(item, (tuple, list)):
                        yield list(item)
                    else:
                        yield [item]

            yield from _chunks(rows(), names)
            del values
            for _ in raw_values:
                pass
            if upstream:
                yield _control_frame(upstream, names, "start")
            terminal = []
            _drain(terminal)
            if terminal:
                yield _control_frame(terminal, names)

        return source._df.mapInPandas(run, inferred)


def _cartesian_pairs(batches):
    import pandas as pd

    controls = {"left": {}, "right": {}}
    for batch in batches:
        pairs = []
        for left, right in zip(batch["a"], batch["b"]):
            if left[:4] == _ACC:
                controls["left"][left] = None
            if right[:4] == _ACC:
                controls["right"][right] = None
            if left[:4] != _ACC and right[:4] != _ACC:
                pairs.append((left, right))
        if pairs:
            yield pd.DataFrame({"v": [_dumps((_loads(a), _loads(b))) for a, b in pairs]})
    replayed = list(controls["left"]) + list(controls["right"])
    if replayed:
        yield _control_frame(replayed, ["v"])


class SparkContext:
    """The parts of SparkContext that make sense over Spark Connect."""

    def __init__(self, spark):
        self._spark = spark
        self.appName = "spark-rust"
        self.master = "spark-rust"
        self.defaultParallelism = 2

    def setCheckpointDir(self, dirName):
        self._spark.conf.set("spark.rust.checkpoint.dir", dirName)

    def getCheckpointDir(self):
        return self._spark.conf.get("spark.rust.checkpoint.dir", "") or None

    def parallelize(self, c, numSlices=None):
        numSlices = int(numSlices) if numSlices is not None else self.defaultParallelism
        if numSlices <= 0:
            raise ValueError("numSlices must be greater than 0")
        rows = [(_dumps(x),) for x in c]
        if rows:
            df = self._spark.createDataFrame(rows, _SCHEMA)
        else:
            df = self._spark.range(0).selectExpr("CAST(NULL AS BINARY) AS v")
        return RDD(df.repartition(numSlices), self, numSlices)

    def range(self, start, end=None, step=1, numSlices=None):
        if end is None:
            start, end = 0, start
        numSlices = int(numSlices) if numSlices is not None else self.defaultParallelism
        if numSlices <= 0:
            raise ValueError("numSlices must be greater than 0")
        df = self._spark.range(start, end, step, numSlices)

        def run(batches):
            import pandas as pd

            for batch in batches:
                yield pd.DataFrame({"v": [_dumps(int(i)) for i in batch["id"]]})

        return RDD(df.mapInPandas(run, _SCHEMA), self, numSlices)

    def emptyRDD(self):
        df = self._spark.range(0, 0, 1, 1).selectExpr("CAST(NULL AS BINARY) AS v")
        return RDD(df, self, 0)

    def textFile(self, name, minPartitions=None, use_unicode=True):
        return self._text(self._spark.read.text(name), "value")

    def wholeTextFiles(self, path, minPartitions=None, use_unicode=True):
        from pyspark.sql import functions as F

        df = self._spark.read.text(path, wholetext=True).select(F.input_file_name().alias("p"), "value")
        partition_count = _known_dataframe_partition_count(df)

        def run(batches):
            import pandas as pd

            for batch in batches:
                yield pd.DataFrame({"v": [_dumps((p, t)) for p, t in zip(batch["p"], batch["value"])]})

        return RDD(df.mapInPandas(run, _SCHEMA), self, partition_count)

    def _text(self, df, column):
        partition_count = _known_dataframe_partition_count(df)

        def run(batches):
            import pandas as pd

            for batch in batches:
                yield pd.DataFrame({"v": [_dumps(t) for t in batch[column]]})

        return RDD(df.mapInPandas(run, _SCHEMA), self, partition_count)

    def union(self, rdds):
        out = rdds[0]
        for rdd in rdds[1:]:
            out = out.union(rdd)
        return out

    def broadcast(self, value):
        return Broadcast(value)

    def accumulator(self, value, accum_param=None):
        import uuid

        if accum_param is None:
            if not isinstance(value, (int, float, complex)):
                raise TypeError(f"No default accumulator param for type {type(value)}")
            accum_param = _AddingParam()
        acc = Accumulator(uuid.uuid4().hex, value, accum_param)
        _DRIVER_ACCUMULATORS[acc.aid] = acc
        return acc

    def setLogLevel(self, logLevel):
        pass

    def setJobGroup(self, groupId, description, interruptOnCancel=False):
        pass

    def stop(self):
        self._spark.stop()


def _dataframe_rdd(df):
    """`df.rdd`: the rows as pyspark Row objects."""

    def run(batches):
        import pandas as pd
        from pyspark.sql import Row

        for batch in batches:
            names = list(batch.columns)
            yield pd.DataFrame(
                {"v": [_dumps(Row(**dict(zip(names, values)))) for values in batch.itertuples(index=False)]}
            )

    return RDD(
        df.mapInPandas(run, _SCHEMA),
        SparkContext(df.sparkSession),
        _known_dataframe_partition_count(df),
    )


def install(trust_server=False):
    """Add `spark.sparkContext`, `df.rdd` and `rdd.toDF()` to Spark Connect.

    Results reach the client as plain data (built-in types, Row, Decimal,
    dates). trust_server=True returns them pickled instead, which allows any
    picklable class but lets a malicious server run code in this client.
    """
    import sys

    global _TRUST_SERVER
    _TRUST_SERVER = trust_server
    # Workers do not have this module installed: ship its code with the closures.
    cloudpickle.register_pickle_by_value(sys.modules[__name__])
    from pyspark.sql.connect.dataframe import DataFrame
    from pyspark.sql.connect.session import SparkSession

    contexts = {}

    def spark_context(session):
        return contexts.setdefault(id(session), SparkContext(session))

    _install_accumulator_metrics()
    SparkSession.sparkContext = property(spark_context)
    DataFrame.rdd = property(_dataframe_rdd)
