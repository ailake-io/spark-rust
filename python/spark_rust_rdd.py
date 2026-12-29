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

Hadoop formats (saveAsHadoopFile, saveAsNewAPIHadoopFile, saveAsSequenceFile,
saveAs*HadoopDataset, hadoopFile, newAPIHadoopFile, sequenceFile, *HadoopRDD)
run on the server's JVM bridge with the Hadoop classes Spark ships. Partition IDs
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
import json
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
        # Without numPartitions the server uses its cores, as local[*] does.
        return relation.range.num_partitions if relation.range.HasField("num_partitions") else None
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


# ---- Hadoop formats ----------------------------------------------------
# Values cross to the JVM bridge as tagged JSON, the Java objects PySpark's
# Pyrolite would give Java: int -> Integer (32-bit) or Long, float ->
# Double, str -> String, bool -> Boolean, bytes/bytearray -> byte[], dict
# -> Map, tuple -> Object[], list -> List, None -> null. Read back, Java's
# values come as Pyrolite unpickles them (byte[] -> bytearray, Object[] ->
# tuple).

_HADOOP_SOURCE = "spark_rust_hadoop"


def _hadoop_enc(value):
    import base64

    def enc(v):
        if v is None or isinstance(v, (bool, str)):
            return v
        if isinstance(v, int):
            if -(2**31) <= v < 2**31:
                return {"i": v}
            if -(2**63) <= v < 2**63:
                return {"j": v}
            return {"z": str(v)}
        if isinstance(v, float):
            return {"d": v}
        if isinstance(v, (bytes, bytearray)):
            return {"y": base64.b64encode(bytes(v)).decode("ascii")}
        if isinstance(v, dict):
            return {"m": [[enc(k), enc(x)] for k, x in v.items()]}
        if isinstance(v, tuple):
            return {"a": [enc(x) for x in v]}
        if isinstance(v, list):
            return {"l": [enc(x) for x in v]}
        raise TypeError(f"cannot write a value of type {type(v).__name__} to a Hadoop output format")

    return json.dumps(enc(value))


def _hadoop_dec(text):
    import base64

    def dec(v):
        if v is None or isinstance(v, (bool, str)):
            return v
        if isinstance(v, dict):
            if "i" in v:
                return v["i"]
            if "j" in v:
                return v["j"]
            if "d" in v:
                return float(v["d"])
            if "f" in v:
                return float(v["f"])
            if "y" in v:
                return bytearray(base64.b64decode(v["y"]))
            if "m" in v:
                return {dec(k): dec(x) for k, x in v["m"]}
            if "a" in v:
                return tuple(dec(x) for x in v["a"])
            if "l" in v:
                return [dec(x) for x in v["l"]]
        return v

    return dec(json.loads(text))


def _hadoop_options(**options):
    """Data source options for the Hadoop provider; `conf` as JSON."""
    out = {}
    for key, value in options.items():
        if value is None:
            continue
        out[key] = json.dumps(dict(value)) if key == "conf" else str(value)
    return out


def _portable_hash(x):
    """PySpark's portable_hash: the workers run with PYTHONHASHSEED=0, as
    PySpark's executors do, so str hashes agree across processes."""
    import sys

    if x is None:
        return 0
    if isinstance(x, tuple):
        h = 0x345678
        for i in x:
            h ^= _portable_hash(i)
            h *= 1000003
            h &= sys.maxsize
        h ^= len(x)
        if h == -1:
            h = -2
        return int(h)
    return hash(x)


def _murmur3_long(value, seed=42):
    """Spark's Murmur3_x86_32.hashLong, as a signed 32-bit int."""
    mask = 0xFFFFFFFF

    def rotl(x, r):
        return ((x << r) | (x >> (32 - r))) & mask

    def mix_k1(k1):
        return (rotl((k1 * 0xCC9E2D51) & mask, 15) * 0x1B873593) & mask

    def mix_h1(h1, k1):
        return (rotl(h1 ^ k1, 13) * 5 + 0xE6546B64) & mask

    value &= 0xFFFFFFFFFFFFFFFF
    h1 = mix_h1(seed, mix_k1(value & mask))
    h1 = mix_h1(h1, mix_k1(value >> 32))
    h1 ^= 8
    h1 ^= h1 >> 16
    h1 = (h1 * 0x85EBCA6B) & mask
    h1 ^= h1 >> 13
    h1 = (h1 * 0xC2B2AE35) & mask
    h1 ^= h1 >> 16
    return h1 - (1 << 32) if h1 & 0x80000000 else h1


def _slices(c, numSlices):
    """The elements of each partition of sc.parallelize(c, numSlices), as
    PySpark slices them: a range by element positions, anything else by
    pickled batches of max(1, min(len // numSlices, 1024)) elements."""
    if isinstance(c, range):
        size = len(c)
        if size == 0:
            return [[] for _ in range(numSlices)]
        step = c[1] - c[0] if size > 1 else 1

        def start(split):
            return c[0] + int(split * size / numSlices) * step

        return [list(range(start(i), start(i + 1), step)) for i in range(numSlices)]
    c = list(c)
    size = max(1, min(len(c) // numSlices, 1024))
    batches = [c[i : i + size] for i in range(0, len(c), size)]
    count = len(batches)
    return [
        [x for batch in batches[i * count // numSlices : (i + 1) * count // numSlices] for x in batch]
        for i in range(numSlices)
    ]


def _murmur3_64(data, seed=0xE17A1465):
    """stream-lib MurmurHash.hash64(byte[]) (MurmurHash64A, Java bytes)."""
    mask = 0xFFFFFFFFFFFFFFFF
    m, r = 0xC6A4A7935BD1E995, 47
    h = seed ^ ((len(data) * m) & mask)
    whole = len(data) >> 3
    for i in range(whole):
        k = (int.from_bytes(data[i * 8 : i * 8 + 8], "little") * m) & mask
        k ^= k >> r
        h ^= (k * m) & mask
        h = (h * m) & mask
    rest = len(data) & 7
    if rest:
        for i in range(rest - 1, -1, -1):
            b = data[whole * 8 + i]
            h ^= ((b - 256 if b >= 128 else b) & mask) << (8 * i) & mask
        h = (h * m) & mask
    h ^= h >> r
    h = (h * m) & mask
    return h ^ (h >> r)


def _hll_cardinality(registers, p):
    """stream-lib HyperLogLogPlus.cardinality() in normal mode."""
    import math

    from spark_rust_hll_tables import BIAS, RAW_ESTIMATE, THRESHOLD

    m = 1 << p
    alpha = {4: 0.673, 5: 0.697, 6: 0.709}.get(p, 0.7213 / (1 + 1.079 / m))
    estimate = alpha * m * m * (1 / sum(1.0 / (1 << r) for r in registers))
    corrected = estimate
    if estimate <= 5 * m and p <= 18:
        # Mean bias of the 6 nearest raw estimates (ties: the later index).
        distances = {}
        for i, raw in enumerate(RAW_ESTIMATE[p - 4]):
            distances[(estimate - raw) ** 2] = i
        nearest = [distances[d] for d in sorted(distances)[:6]]
        corrected = estimate - sum(BIAS[p - 4][i] for i in nearest) / len(nearest)
    zeros = registers.count(0)
    linear = m * math.log(m / zeros) if zeros else corrected
    threshold = THRESHOLD[p - 4] if p <= 18 else float("inf")
    return int(math.floor((linear if linear <= threshold else corrected) + 0.5))


def _xorshift_next_int(seed, bound):
    """new XORShiftRandom(seed).nextInt(bound), as Spark's coalesce uses."""
    mask32, mask64 = 0xFFFFFFFF, 0xFFFFFFFFFFFFFFFF

    def to_int(x):
        x &= mask32
        return x - (1 << 32) if x & 0x80000000 else x

    def rotl(x, r):
        return ((x << r) | (x >> (32 - r))) & mask32

    def mix_last(h, k):
        k = (k * 0xCC9E2D51) & mask32
        k = (rotl(k, 15) * 0x1B873593) & mask32
        return h ^ k

    def mix(h, k):
        return (rotl(mix_last(h, k), 13) * 5 + 0xE6546B64) & mask32

    def bytes_hash(data, h):
        # scala.util.hashing.MurmurHash3.bytesHash
        h &= mask32
        whole = len(data) // 4 * 4
        for i in range(0, whole, 4):
            h = mix(h, int.from_bytes(data[i : i + 4], "little"))
        rest, k = len(data) - whole, 0
        if rest == 3:
            k ^= data[whole + 2] << 16
        if rest >= 2:
            k ^= data[whole + 1] << 8
        if rest >= 1:
            k ^= data[whole]
            h = mix_last(h, k)
        h ^= len(data)
        h ^= h >> 16
        h = (h * 0x85EBCA6B) & mask32
        h ^= h >> 13
        h = (h * 0xC2B2AE35) & mask32
        return h ^ (h >> 16)

    data = (seed & mask64).to_bytes(8, "big")
    low = bytes_hash(data, 0x3C074A61)
    high = bytes_hash(data, low)
    state = ((high << 32) | low) & mask64

    def next_bits(bits):
        nonlocal state
        x = state ^ ((state << 21) & mask64)
        x ^= x >> 35
        x ^= (x << 4) & mask64
        state = x
        return to_int(x & ((1 << bits) - 1))

    r = next_bits(31)
    m = bound - 1
    if bound & m == 0:
        return to_int((bound * r) >> 31)
    u = r
    while True:
        r = u % bound
        if to_int(u - r + m) >= 0:
            return r
        u = next_bits(31)


_PLACEMENT_KEYS = {}


def _placement_keys(n):
    """keys[t]: a long that DataFrame.repartition(n, col) sends to partition t
    (Spark's hash partitioning, which the server reproduces)."""
    keys = _PLACEMENT_KEYS.get(n)
    if keys is None:
        keys = [None] * n
        missing, value = n, 0
        while missing:
            target = _murmur3_long(value) % n
            if keys[target] is None:
                keys[target] = value
                missing -= 1
            value += 1
        _PLACEMENT_KEYS[n] = keys
    return keys


def _placed(df, n, sort_columns):
    """`df` (p, ordering columns..., v) moved so row p=keys[t] lands in
    partition t, each partition in `sort_columns` order."""
    return df.repartition(n, "p").sortWithinPartitions(*sort_columns).select("v")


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


_RDD_IDS = [0]


def _BoundedFloat(mean, confidence, low, high):
    try:
        from pyspark.core.rdd import BoundedFloat
    except ImportError:  # pyspark-client ships no pyspark.core

        class BoundedFloat(float):
            def __new__(cls, mean, confidence, low, high):
                obj = float.__new__(cls, mean)
                obj.confidence, obj.low, obj.high = confidence, low, high
                return obj

    return BoundedFloat(mean, confidence, low, high)


def _unpersist_frames(frames):
    for frame in list(frames):
        try:
            frame.unpersist(blocking=False)
        except Exception:
            pass
    frames.clear()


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
        self._internal_caches = []
        self._discovery_caches = None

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
        return self.coalesce(numPartitions, shuffle=True)

    def coalesce(self, numPartitions, shuffle=False):
        """Spark's placement: with shuffle each source partition deals its
        10-element batches round-robin from XORShiftRandom(index).nextInt(n);
        without, consecutive source partitions merge into ranges."""
        if not numPartitions > 0:
            raise ValueError("Number of partitions must be positive.")
        if self._partition_count == 0 and not shuffle:
            return self
        if shuffle:
            n = numPartitions

            def targets(index, values):
                position = _xorshift_next_int(index, n)
                for start in range(0, len(values), 10):
                    position += 1
                    for value in values[start : start + 10]:
                        yield position % n, value

            return self._moved(n, targets)
        current = self._partition_count if self._partition_count is not None else self.getNumPartitions()
        if numPartitions >= current:
            return self
        n = numPartitions
        group = [i for i in range(n) for _ in range(i * current // n, (i + 1) * current // n)]

        def merged(index, values):
            return ((group[index], value) for value in values)

        return self._moved(n, merged)

    def cache(self):
        return self.persist()

    def persist(self, storageLevel=None):
        from pyspark import StorageLevel

        if storageLevel is None:
            storageLevel = StorageLevel.MEMORY_ONLY
        current = getattr(self, "_storage_level", None)
        if current is not None and current != storageLevel:
            raise RuntimeError(
                "org.apache.spark.SparkUnsupportedOperationException: "
                "Cannot change storage level of an RDD after it was already assigned a level"
            )
        # One local copy, as Spark local mode keeps: replicas and off-heap
        # (without off-heap memory) end up as on-heap memory/disk blocks.
        local = StorageLevel(storageLevel.useDisk, storageLevel.useMemory, False, storageLevel.deserialized, 1)
        self._df.persist(storageLevel=local)
        self._storage_level = storageLevel
        self._persisted = storageLevel.useMemory or storageLevel.useDisk or storageLevel.useOffHeap
        return self

    def unpersist(self, blocking=False):
        self._df.unpersist(blocking=blocking)
        for frame in list(self._internal_caches):
            try:
                frame.unpersist(blocking=blocking)
            except Exception:
                pass
        self._internal_caches.clear()
        if self._discovery_caches is not None:
            self._discovery_caches.clear()
        self._storage_level = None
        self._persisted = False
        return self

    @property
    def is_cached(self):
        return getattr(self, "_storage_level", None) is not None

    @is_cached.setter
    def is_cached(self, value):
        pass

    def getStorageLevel(self):
        from pyspark import StorageLevel

        return getattr(self, "_storage_level", None) or StorageLevel(False, False, False, False, 1)

    def partitionBy(self, numPartitions, partitionFunc=None):
        """Pair (k, v) moves to partition partitionFunc(k) % numPartitions;
        each partition keeps source-partition then source order, as Spark's
        shuffle reads its map outputs."""
        if numPartitions is None:
            numPartitions = self._defaultReducePartitions()
        func = partitionFunc or _portable_hash
        return self._moved(numPartitions, lambda _, values: ((func(kv[0]) % numPartitions, kv) for kv in values))

    def _moved(self, n, targets):
        """Each element to partition t of n for (t, x) in targets(source
        index, source elements); a partition reads its sources in order."""
        keys = _placement_keys(n)

        def run(batches):
            import os

            source = int(os.environ.get("SPARK_RUST_PARTITION_ID", "0"))
            sink = []

            def rows():
                position = 0
                for target, value in targets(source, list(_values(batches, sink))):
                    yield (keys[target], source, position, _dumps(value))
                    position += 1
                for update in sink:
                    yield (keys[0], source, position, update)
                    position += 1

            return _chunks(rows(), ["p", "s", "i", "v"])

        return self._derived(
            lambda: _placed(self._df.mapInPandas(run, "p long, s long, i long, v binary"), n, ("s", "i")),
            n,
        )

    def _defaultReducePartitions(self):
        conf = self.context._spark.conf.get("spark.default.parallelism", None)
        if conf:
            return int(conf)
        if self._partition_count is not None:
            return self._partition_count
        return self.getNumPartitions()

    def combineByKey(self, createCombiner, mergeValue, mergeCombiners, numPartitions=None, partitionFunc=None):
        """PySpark's shuffle: combine within each partition (first-seen key
        order), partitionBy, then merge combiners per partition."""
        if numPartitions is None:
            numPartitions = self._defaultReducePartitions()

        def combine_locally(it):
            combined = {}
            for k, v in it:
                combined[k] = mergeValue(combined[k], v) if k in combined else createCombiner(v)
            return iter(combined.items())

        def merge(it):
            merged = {}
            for k, c in it:
                merged[k] = mergeCombiners(merged[k], c) if k in merged else c
            return iter(merged.items())

        return self.mapPartitions(combine_locally, True).partitionBy(numPartitions, partitionFunc).mapPartitions(merge, True)

    def groupByKey(self, numPartitions=None, partitionFunc=None):
        def append(xs, x):
            xs.append(x)
            return xs

        def extend(a, b):
            a.extend(b)
            return a

        # Values come back as lists (Spark's ResultIterable wraps one).
        return self.combineByKey(lambda x: [x], append, extend, numPartitions, partitionFunc)

    def reduceByKey(self, func, numPartitions=None, partitionFunc=None):
        return self.combineByKey(lambda x: x, func, func, numPartitions, partitionFunc)

    def aggregateByKey(self, zeroValue, seqFunc, combFunc, numPartitions=None, partitionFunc=None):
        import copy

        return self.combineByKey(
            lambda v: seqFunc(copy.deepcopy(zeroValue), v), seqFunc, combFunc, numPartitions, partitionFunc
        )

    def foldByKey(self, zeroValue, func, numPartitions=None, partitionFunc=None):
        import copy

        return self.combineByKey(
            lambda v: func(copy.deepcopy(zeroValue), v), func, func, numPartitions, partitionFunc
        )

    def distinct(self, numPartitions=None):
        return self.map(lambda x: (x, None)).reduceByKey(lambda x, _: x, numPartitions).map(lambda x: x[0])

    def _cogroup_all(self, rdds, numPartitions):
        """pyspark.join.python_cogroup: one list per RDD, in order."""
        count = len(rdds)
        tagged = rdds[0].mapValues(lambda v: (0, v))
        for i, rdd in enumerate(rdds[1:], 1):
            tagged = tagged.union(rdd.mapValues(lambda v, i=i: (i, v)))

        def dispatch(values):
            bufs = [[] for _ in range(count)]
            for i, v in values:
                bufs[i].append(v)
            return tuple(bufs)

        return tagged.groupByKey(numPartitions).mapValues(dispatch)

    def cogroup(self, other, numPartitions=None):
        return self._cogroup_all((self, other), numPartitions)

    def groupWith(self, other, *others):
        return self._cogroup_all((self, other) + others, None)

    def _join(self, other, numPartitions, keep_left, keep_right):
        """pyspark.join._do_python_join with the matching dispatch."""

        def dispatch(values):
            left, right = [], []
            for n, v in values:
                (left if n == 1 else right).append(v)
            if keep_left and not right:
                right.append(None)
            if keep_right and not left:
                left.append(None)
            return ((v, w) for v in left for w in right)

        tagged = self.mapValues(lambda v: (1, v)).union(other.mapValues(lambda v: (2, v)))
        return tagged.groupByKey(numPartitions).flatMapValues(dispatch)

    def join(self, other, numPartitions=None):
        return self._join(other, numPartitions, False, False)

    def leftOuterJoin(self, other, numPartitions=None):
        return self._join(other, numPartitions, True, False)

    def rightOuterJoin(self, other, numPartitions=None):
        return self._join(other, numPartitions, False, True)

    def fullOuterJoin(self, other, numPartitions=None):
        return self._join(other, numPartitions, True, True)

    def subtractByKey(self, other, numPartitions=None):
        return (
            self.cogroup(other, numPartitions)
            .filter(lambda pair: pair[1][0] and not pair[1][1])
            .flatMapValues(lambda x: x[0])
        )

    def subtract(self, other, numPartitions=None):
        return self.map(lambda x: (x, True)).subtractByKey(other.map(lambda x: (x, True)), numPartitions).keys()

    def intersection(self, other):
        return (
            self.map(lambda v: (v, None))
            .cogroup(other.map(lambda v: (v, None)))
            .filter(lambda k_vs: all(k_vs[1]))
            .keys()
        )


    def cartesian(self, other):
        from pyspark.sql import functions as F

        p_left = self._partition_count
        p_right = other._partition_count
        out_parts = (
            p_left * p_right
            if p_left is not None and p_right is not None
            else None
        )

        # Track any temporary discovery caches created when partition counts
        # are unknown so repeated builds reuse one cache and `unpersist()` / GC
        # always release it instead of leaking cached relations on the server.
        discovery_caches = {}
        owned_caches = []

        def _resolve_parts(src, known):
            if known is not None:
                return known, src._df
            inferred = _known_dataframe_partition_count(src._df)
            if inferred is not None:
                return inferred, src._df

            cache_key = (id(src), src._lineage_token())
            cached_entry = discovery_caches.get(cache_key)
            if cached_entry is not None:
                return cached_entry

            # Unknown metadata (e.g. eager Python relation): cache once before
            # discovering partition IDs so upstream callbacks/accumulators run
            # once instead of being re-evaluated during cartesian execution.
            cached_df = src._df.cache()

            def _part_id(batches):
                import os
                import pandas as pd

                for _ in batches:
                    pass
                yield pd.DataFrame({"pid": [int(os.environ.get("SPARK_RUST_PARTITION_ID", "0"))]})

            ids = [
                int(r["pid"])
                for r in cached_df.mapInPandas(_part_id, "pid int").collect()
            ]
            entry = (((max(ids) + 1) if ids else 0), cached_df)
            discovery_caches[cache_key] = entry
            owned_caches.append(cached_df)
            return entry

        def build():
            left_src, left_funcs = self._take_partition_source()
            right_src, right_funcs = other._take_partition_source()
            nl, left_df = _resolve_parts(left_src, p_left)
            nr, right_df = _resolve_parts(right_src, p_right)
            if nl == 0 or nr == 0:
                return self.context._spark.range(0, 0, 1, 1).selectExpr(
                    "CAST(NULL AS BINARY) AS v"
                )

            n_out = nl * nr
            keys = _placement_keys(n_out)
            num_left = nl
            num_right = nr
            l_funcs = left_funcs
            r_funcs = right_funcs
            chunk_limit = 2048

            # Distributed CartesianRDD without driver data collection:
            # replicate each left partition lp -> (lp * nr + rp) and each right
            # partition rp -> (lp * nr + rp), then evaluate left's lineage once
            # per (lp, rp) pair and re-evaluate right's lineage once per left item
            # (never evaluating right when left's partition yields zero items).
            def tag_left(batches):
                import os

                lp = int(os.environ.get("SPARK_RUST_PARTITION_ID", "0"))
                upstream = []
                buf = []
                # Sentinel ensures every (lp, rp) output partition runs even when empty.
                for rp in range(num_right):
                    buf.append((keys[lp * num_right + rp], -1, -1, b""))
                seq = 0
                for batch in batches:
                    for b in batch["v"]:
                        raw = bytes(b)
                        if raw[:4] == _ACC:
                            upstream.append(raw)
                        else:
                            for rp in range(num_right):
                                buf.append((keys[lp * num_right + rp], 0, seq, raw))
                            seq += 1
                            if len(buf) >= chunk_limit:
                                yield from _chunks(buf, ["p", "side", "seq", "v"])
                                buf = []
                if upstream:
                    target = keys[lp * num_right]
                    for u_seq, ctrl in enumerate(upstream):
                        buf.append((target, 2, u_seq, ctrl))
                        if len(buf) >= chunk_limit:
                            yield from _chunks(buf, ["p", "side", "seq", "v"])
                            buf = []
                if buf:
                    yield from _chunks(buf, ["p", "side", "seq", "v"])

            def tag_right(batches):
                import os

                rp = int(os.environ.get("SPARK_RUST_PARTITION_ID", "0"))
                upstream = []
                buf = []
                seq = 0
                for batch in batches:
                    for b in batch["v"]:
                        raw = bytes(b)
                        if raw[:4] == _ACC:
                            upstream.append(raw)
                        else:
                            for lp in range(num_left):
                                buf.append((keys[lp * num_right + rp], 1, seq, raw))
                            seq += 1
                            if len(buf) >= chunk_limit:
                                yield from _chunks(buf, ["p", "side", "seq", "v"])
                                buf = []
                if upstream:
                    target = keys[rp]
                    for u_seq, ctrl in enumerate(upstream):
                        buf.append((target, 2, u_seq, ctrl))
                        if len(buf) >= chunk_limit:
                            yield from _chunks(buf, ["p", "side", "seq", "v"])
                            buf = []
                if buf:
                    yield from _chunks(buf, ["p", "side", "seq", "v"])

            def run_cartesian_partition(batches):
                import os
                import struct
                import tempfile

                pid = int(os.environ.get("SPARK_RUST_PARTITION_ID", "0"))
                lp = pid // num_right
                rp = pid % num_right
                spill_bytes = int(
                    os.environ.get("SPARK_RUST_CARTESIAN_SPILL_BYTES", str(4 * 1024 * 1024))
                )
                l_spool = tempfile.SpooledTemporaryFile(max_size=spill_bytes)
                r_spool = tempfile.SpooledTemporaryFile(max_size=spill_bytes)
                l_count = 0
                upstream_ctrl = []

                def _iter_spool(spool):
                    spool.seek(0)
                    while True:
                        hdr = spool.read(4)
                        if not hdr:
                            break
                        (n,) = struct.unpack("<I", hdr)
                        yield _loads(spool.read(n))

                try:
                    for batch in batches:
                        for side, raw in zip(batch["side"], batch["v"]):
                            s = int(side)
                            if s == 0:
                                raw_b = bytes(raw)
                                l_spool.write(struct.pack("<I", len(raw_b)))
                                l_spool.write(raw_b)
                                l_count += 1
                            elif s == 1:
                                raw_b = bytes(raw)
                                r_spool.write(struct.pack("<I", len(raw_b)))
                                r_spool.write(raw_b)
                            elif s == 2:
                                upstream_ctrl.append(bytes(raw))

                    out_buf = []
                    if l_count > 0 or l_funcs:
                        os.environ["SPARK_RUST_PARTITION_ID"] = str(lp)
                        l_iter = _iter_spool(l_spool)
                        for fn in l_funcs:
                            l_iter = iter(fn(l_iter))

                        # Stream emitted pairs in bounded chunks while reading both
                        # sides lazily from spooled storage so skewed partitions stay
                        # memory-bounded even when inputs exceed RAM thresholds.
                        for l_item in l_iter:
                            os.environ["SPARK_RUST_PARTITION_ID"] = str(rp)
                            r_iter = _iter_spool(r_spool)
                            for fn in r_funcs:
                                r_iter = iter(fn(r_iter))
                            for r_item in r_iter:
                                out_buf.append((_dumps((l_item, r_item)),))
                                if len(out_buf) >= chunk_limit:
                                    yield from _chunks(out_buf, ["v"])
                                    out_buf = []

                    os.environ["SPARK_RUST_PARTITION_ID"] = str(pid)
                    terminal = []
                    _drain(terminal)
                    for ctrl in upstream_ctrl:
                        out_buf.append((ctrl,))
                    for ctrl in terminal:
                        out_buf.append((ctrl,))
                    if out_buf:
                        yield from _chunks(out_buf, ["v"])
                finally:
                    l_spool.close()
                    r_spool.close()

            part_schema = "p long, side int, seq long, v binary"
            left_expanded = left_df.mapInPandas(tag_left, part_schema)
            right_expanded = right_df.mapInPandas(tag_right, part_schema)
            combined = (
                left_expanded.unionAll(right_expanded)
                .repartition(n_out, "p")
                .sortWithinPartitions("side", "seq")
            )
            return combined.mapInPandas(run_cartesian_partition, _SCHEMA)

        import weakref

        res = self._derived(build, partition_count=out_parts, other=other)
        res._internal_caches = owned_caches
        res._discovery_caches = discovery_caches
        weakref.finalize(res, _unpersist_frames, owned_caches)
        return res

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
        # A generator, as PySpark's: the job runs on the first next().
        yield from self.collect()

    def toDebugString(self):
        """Spark's lineage text shape; RDD ids and call sites are this
        client's, not a JVM's."""
        lines = []

        def walk(rdd, depth):
            count = rdd._partition_count if rdd._partition_count is not None else "?"
            pad = " |  " * depth if depth else ""
            lines.append(f"{pad}({count}) PythonRDD[{rdd.id()}] at RDD at PythonRDD.scala:59 []" if not depth
                         else f"{pad}PythonRDD[{rdd.id()}] at RDD at PythonRDD.scala:59 []")
            for parent in rdd._parents:
                walk(parent, depth + 1)

        walk(self, 0)
        return "\n".join(lines).encode()

    # Statistics, sampling and the other PySpark methods built from the
    # operations above, with Spark's Python semantics (pyspark.statcounter,
    # pyspark.rddsampler and pyspark.join ship with the Connect client).

    def stats(self):
        import functools

        from pyspark.statcounter import StatCounter

        # Partial counters travel as plain tuples (safe client values) and
        # merge on the client in partition order, as Spark's reduce does.
        def partial(it):
            c = StatCounter(it)
            return [(c.n, float(c.mu), float(c.m2), float(c.maxValue), float(c.minValue))]

        def counter(t):
            import numpy

            c = StatCounter()
            c.n, c.mu, c.m2 = t[0], t[1], t[2]
            # numpy.maximum/minimum made them numpy floats once a value came in.
            c.maxValue, c.minValue = (numpy.float64(t[3]), numpy.float64(t[4])) if t[0] else (t[3], t[4])
            return c

        counters = [counter(t) for t in self.mapPartitions(partial).collect()]
        if not counters:
            raise ValueError("Can not reduce() empty RDD")
        return functools.reduce(lambda a, b: a.mergeStats(b), counters)

    def stdev(self):
        return self.stats().stdev()

    def sampleStdev(self):
        return self.stats().sampleStdev()

    def variance(self):
        return self.stats().variance()

    def sampleVariance(self):
        return self.stats().sampleVariance()

    def histogram(self, buckets):
        import bisect
        from math import isinf, isnan

        if isinstance(buckets, int):
            if buckets < 1:
                raise ValueError("number of buckets must be >= 1")

            def comparable(x):
                return x is not None and not (type(x) is float and isnan(x))

            filtered = self.filter(comparable)
            try:
                minv, maxv = filtered.map(lambda x: (x, x)).reduce(
                    lambda a, b: (min(a[0], b[0]), max(a[1], b[1]))
                )
            except TypeError as e:
                if " empty " in str(e):
                    raise ValueError("can not generate buckets from empty RDD")
                raise
            if minv == maxv or buckets == 1:
                return [minv, maxv], [filtered.count()]
            try:
                inc = (maxv - minv) / buckets
            except TypeError:
                raise TypeError("Can not generate buckets with non-number in RDD")
            if isinf(inc):
                raise ValueError("Can not generate buckets with infinite value")
            inc = int(inc)
            if inc * buckets != maxv - minv:
                inc = (maxv - minv) * 1.0 / buckets
            buckets = [i * inc + minv for i in range(buckets)]
            buckets.append(maxv)
            even = True
        elif isinstance(buckets, (list, tuple)):
            if len(buckets) < 2:
                raise ValueError("buckets should have more than one value")
            if any(i is None or isinstance(i, float) and isnan(i) for i in buckets):
                raise ValueError("can not have None or NaN in buckets")
            if sorted(buckets) != list(buckets):
                raise ValueError("buckets should be sorted")
            if len(set(buckets)) != len(buckets):
                raise ValueError("buckets should not contain duplicated values")
            minv, maxv = buckets[0], buckets[-1]
            even, inc = False, None
            try:
                steps = [buckets[i + 1] - buckets[i] for i in range(len(buckets) - 1)]
            except TypeError:
                pass
            else:
                if max(steps) - min(steps) < 1e-10:
                    even = True
                    inc = (maxv - minv) / (len(buckets) - 1)
        else:
            raise TypeError("buckets should be a list or tuple or number(int or long)")

        def count(it):
            counters = [0] * len(buckets)
            for i in it:
                if i is None or (isinstance(i, float) and isnan(i)) or i > maxv or i < minv:
                    continue
                counters[int((i - minv) / inc) if even else bisect.bisect_right(buckets, i) - 1] += 1
            last = counters.pop()
            counters[-1] += last
            return [counters]

        return buckets, self.mapPartitions(count).reduce(lambda a, b: [i + j for i, j in zip(a, b)])

    def treeAggregate(self, zeroValue, seqOp, combOp, depth=2):
        from math import ceil

        if depth < 1:
            raise ValueError("Depth cannot be smaller than 1 but got %d." % depth)
        if self.getNumPartitions() == 0:
            return zeroValue

        def aggregate(it):
            acc = zeroValue
            for obj in it:
                acc = seqOp(acc, obj)
            yield acc

        partial = self.mapPartitions(aggregate)
        numPartitions = partial.getNumPartitions()
        scale = max(int(ceil(pow(numPartitions, 1.0 / depth))), 2)
        while numPartitions > scale + numPartitions / scale:
            numPartitions /= scale
            current = int(numPartitions)
            partial = (
                partial.mapPartitionsWithIndex(lambda i, it, n=current: ((i % n, obj) for obj in it))
                .reduceByKey(combOp, current)
                .values()
            )
        return partial.reduce(combOp)

    def treeReduce(self, f, depth=2):
        if depth < 1:
            raise ValueError("Depth cannot be smaller than 1 but got %d." % depth)

        def op(x, y):
            if x[1]:
                return y
            if y[1]:
                return x
            return f(x[0], y[0]), False

        reduced = self.map(lambda x: (x, False)).treeAggregate((None, True), op, op, depth)
        if reduced[1]:
            raise ValueError("Cannot reduce empty RDD.")
        return reduced[0]

    def reduceByKeyLocally(self, func):
        def reduce_partition(it):
            m = {}
            for k, v in it:
                m[k] = func(m[k], v) if k in m else v
            yield m

        def merge(m1, m2):
            for k, v in m2.items():
                m1[k] = func(m1[k], v) if k in m1 else v
            return m1

        return self.mapPartitions(reduce_partition).reduce(merge)

    def sample(self, withReplacement, fraction, seed=None):
        from pyspark.rddsampler import RDDSampler

        if not fraction >= 0:
            raise ValueError("Fraction must be nonnegative.")
        return self.mapPartitionsWithIndex(RDDSampler(withReplacement, fraction, seed).func, True)

    def sampleByKey(self, withReplacement, fractions, seed=None):
        from pyspark.rddsampler import RDDStratifiedSampler

        for fraction in fractions.values():
            assert fraction >= 0.0, "Negative fraction value: %s" % fraction
        return self.mapPartitionsWithIndex(RDDStratifiedSampler(withReplacement, fractions, seed).func, True)

    def randomSplit(self, weights, seed=None):
        import random
        from pyspark.rddsampler import RDDRangeSampler

        if not all(w >= 0 for w in weights):
            raise ValueError("Weights must be nonnegative")
        total = float(sum(weights))
        if not total > 0:
            raise ValueError("Sum of weights must be positive")
        bounds = [0.0]
        for w in weights:
            bounds.append(bounds[-1] + w / total)
        if seed is None:
            seed = random.randint(0, 2**32 - 1)
        return [
            self.mapPartitionsWithIndex(RDDRangeSampler(lb, ub, seed).func, True)
            for lb, ub in zip(bounds, bounds[1:])
        ]

    @staticmethod
    def _computeFractionForSampleSize(sampleSizeLowerBound, total, withReplacement):
        from math import exp, log, sqrt

        fraction = float(sampleSizeLowerBound) / total
        if withReplacement:
            numStDev = 5
            if sampleSizeLowerBound < 12:
                numStDev = 9
            return fraction + numStDev * sqrt(fraction / total)
        delta = 0.00005
        gamma = -log(delta) / total
        return min(1, fraction + gamma + sqrt(gamma * gamma + 2 * gamma * fraction))

    def takeSample(self, withReplacement, num, seed=None):
        import random
        import sys
        from math import sqrt

        maxSampleSize = sys.maxsize - int(10.0 * sqrt(sys.maxsize))
        if num < 0:
            raise ValueError("Sample size cannot be negative.")
        if num > maxSampleSize:
            raise ValueError("Sample size cannot be greater than %d." % maxSampleSize)
        if num == 0 or self.getNumPartitions() == 0:
            return []
        initialCount = self.count()
        if initialCount == 0:
            return []
        rand = random.Random(seed)
        if (not withReplacement) and num >= initialCount:
            samples = self.collect()
            rand.shuffle(samples)
            return samples
        fraction = RDD._computeFractionForSampleSize(num, initialCount, withReplacement)
        samples = self.sample(withReplacement, fraction, seed).collect()
        while len(samples) < num:
            seed = rand.randint(0, sys.maxsize)
            samples = self.sample(withReplacement, fraction, seed).collect()
        rand.shuffle(samples)
        return samples[0:num]

    def zipWithUniqueId(self):
        n = self.getNumPartitions()
        return self.mapPartitionsWithIndex(lambda k, it: ((v, i * n + k) for i, v in enumerate(it)))

    def zip(self, other):
        n = self.getNumPartitions()
        if n != other.getNumPartitions():
            raise ValueError("Can only zip with RDD which has the same number of partitions")

        def tag(p, it):
            return (((p, i), v) for i, v in enumerate(it))

        def pair(it):
            for _, (left, right) in sorted(it, key=lambda kv: kv[0][1]):
                if len(left) != 1 or len(right) != 1:
                    raise RuntimeError(
                        "org.apache.spark.SparkException: Can only zip RDDs with same number of elements in each partition"
                    )
                yield left[0], right[0]

        return (
            self.mapPartitionsWithIndex(tag)
            .cogroup(other.mapPartitionsWithIndex(tag))
            .partitionBy(n, lambda key: key[0])
            .mapPartitions(pair)
        )

    def groupBy(self, f, numPartitions=None, partitionFunc=None):
        return self.map(lambda x: (f(x), x)).groupByKey(numPartitions, partitionFunc)

    def lookup(self, key):
        return self.filter(lambda kv: kv[0] == key).values().collect()

    def repartitionAndSortWithinPartitions(
        self, numPartitions=None, partitionFunc=None, ascending=True, keyfunc=lambda x: x
    ):
        if numPartitions is None:
            numPartitions = self.getNumPartitions()
        return self.partitionBy(numPartitions, partitionFunc).mapPartitions(
            lambda it: iter(sorted(it, key=lambda kv: keyfunc(kv[0]), reverse=not ascending)), True
        )

    def mapPartitionsWithSplit(self, f, preservesPartitioning=False):
        import warnings

        warnings.warn(
            "mapPartitionsWithSplit is deprecated; use mapPartitionsWithIndex instead", stacklevel=2
        )
        return self.mapPartitionsWithIndex(f, preservesPartitioning)

    def pipe(self, command, env=None, checkCode=False):
        env = dict(env or {})

        def run(it):
            import shlex
            from subprocess import PIPE, Popen
            from threading import Thread

            proc = Popen(shlex.split(command), env=env, stdin=PIPE, stdout=PIPE)

            def feed(out):
                for obj in it:
                    out.write((str(obj).rstrip("\n") + "\n").encode("utf-8"))
                out.close()

            Thread(target=feed, args=[proc.stdin]).start()

            def check():
                proc.wait()
                if checkCode and proc.returncode:
                    from pyspark.errors import PySparkRuntimeError

                    raise PySparkRuntimeError(
                        errorClass="PIPE_FUNCTION_EXITED",
                        messageParameters={"func_name": command, "error_code": str(proc.returncode)},
                    )
                return iter(())

            return (
                line.rstrip(b"\n").decode("utf-8")
                for line in itertools.chain(iter(proc.stdout.readline, b""), check())
            )

        return self.mapPartitions(run)

    # Approximate actions: this server finishes the job before returning, so
    # the result is exact with confidence 1.0, as Spark's evaluators report
    # for a completed job.
    def sumApprox(self, timeout, confidence=0.95):
        total = float(sum(self.mapPartitions(lambda it: [float(sum(it))]).collect()))
        return _BoundedFloat(total, 1.0, total, total)

    def meanApprox(self, timeout, confidence=0.95):
        stats = self.map(float).stats()
        mean = stats.mean() if stats.count() else float("nan")
        return _BoundedFloat(mean, 1.0, mean, mean)

    def countApprox(self, timeout, confidence=0.95):
        return int(self.mapPartitions(lambda it: [float(sum(1 for _ in it))]).sumApprox(timeout, confidence))

    def countApproxDistinct(self, relativeSD=0.05):
        """Spark's HyperLogLog++ (stream-lib HyperLogLogPlus(p, 0)) over
        portable_hash(x) & 0xFFFFFFFF: the same estimate as Spark."""
        from math import ceil, log

        if relativeSD < 0.000017:
            raise ValueError("relativeSD should be greater than 0.000017")
        p = max(4, int(ceil(2.0 * log(1.054 / relativeSD) / log(2))))

        def registers(it):
            reg = [0] * (1 << p)
            for x in it:
                h = _murmur3_64(str(_portable_hash(x) & 0xFFFFFFFF).encode())
                w = ((h << p) & 0xFFFFFFFFFFFFFFFF) | (1 << (p - 1))
                idx = h >> (64 - p)
                reg[idx] = max(reg[idx], 65 - w.bit_length())
            return [reg]

        merged = [0] * (1 << p)
        for reg in self.mapPartitions(registers).collect():
            merged = [max(a, b) for a, b in zip(merged, reg)]
        return _hll_cardinality(merged, p)

    def barrier(self):
        return RDDBarrier(self)

    def cleanShuffleDependencies(self, blocking=False):
        # No shuffle files outlive a Connect query here.
        return None

    def id(self):
        if getattr(self, "_id", None) is None:
            _RDD_IDS[0] += 1
            self._id = _RDD_IDS[0]
        return self._id

    def name(self):
        return getattr(self, "_name", None) or None

    def setName(self, name):
        self._name = name
        return self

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
        def _codec_name(codec_class):
            if not codec_class:
                return None
            low = str(codec_class).lower()
            if "gzip" in low or low == "gz":
                return "gzip"
            if "bzip2" in low or low == "bz2":
                return "bzip2"
            if "deflate" in low or "defaultcodec" in low:
                return "deflate"
            if "snappy" in low:
                return "snappy"
            if "lz4" in low:
                return "lz4"
            if "zstd" in low or "zstandard" in low:
                return "zstd"
            return str(codec_class)

        codec = _codec_name(compressionCodecClass)
        writer = self.toTextDF().write.option("spark.rust.text.rddLayout", "true")
        if self._partition_count is not None:
            writer = writer.option(
                "spark.rust.text.expectedPartitions", str(self._partition_count)
            )
        if codec:
            writer = writer.option("compression", codec)
        writer.text(str(path))

    def _hadoop_df(self):
        """The pairs as `part, key, value` rows (tagged JSON) for the bridge."""
        import os

        def run(batches):
            upstream = []
            values = _values(batches, upstream)
            part = int(os.environ.get("SPARK_RUST_PARTITION_ID", "0"))
            rows = ((part, _hadoop_enc(k), _hadoop_enc(v)) for k, v in values)
            yield from _chunks(rows, ["part", "key", "value"])
            if upstream:
                yield _control_frame(upstream, ["part", "key", "value"], "start")
            terminal = []
            _drain(terminal)
            if terminal:
                yield _control_frame(terminal, ["part", "key", "value"])

        return self._df.mapInPandas(run, "part int, key string, value string")

    def _save_hadoop(self, path, **options):
        try:
            options["partitions"] = self.getNumPartitions()
        except NotImplementedError:
            pass
        writer = self._hadoop_df().write.format(_HADOOP_SOURCE).options(**_hadoop_options(**options))
        writer.save(path) if path is not None else writer.save()

    def saveAsSequenceFile(self, path, compressionCodecClass=None):
        self._save_hadoop(
            path, api="old", outputFormat="org.apache.hadoop.mapred.SequenceFileOutputFormat",
            codec=compressionCodecClass,
        )

    def saveAsHadoopFile(self, path, outputFormatClass, keyClass=None, valueClass=None,
                         keyConverter=None, valueConverter=None, conf=None, compressionCodecClass=None):
        self._save_hadoop(
            path, api="old", outputFormat=outputFormatClass, keyClass=keyClass, valueClass=valueClass,
            keyConverter=keyConverter, valueConverter=valueConverter, conf=conf, codec=compressionCodecClass,
        )

    def saveAsNewAPIHadoopFile(self, path, outputFormatClass, keyClass=None, valueClass=None,
                               keyConverter=None, valueConverter=None, conf=None):
        self._save_hadoop(
            path, api="new", outputFormat=outputFormatClass, keyClass=keyClass, valueClass=valueClass,
            keyConverter=keyConverter, valueConverter=valueConverter, conf=conf,
        )

    def saveAsHadoopDataset(self, conf, keyConverter=None, valueConverter=None):
        self._save_hadoop(
            None, api="old", outputFormat=(conf or {}).get("mapred.output.format.class"),
            keyClass=(conf or {}).get("mapreduce.job.output.key.class"),
            valueClass=(conf or {}).get("mapreduce.job.output.value.class"),
            keyConverter=keyConverter, valueConverter=valueConverter, conf=conf,
        )

    def saveAsNewAPIHadoopDataset(self, conf, keyConverter=None, valueConverter=None):
        self._save_hadoop(
            None, api="new", outputFormat=(conf or {}).get("mapreduce.job.outputformat.class"),
            keyClass=(conf or {}).get("mapreduce.job.output.key.class"),
            valueClass=(conf or {}).get("mapreduce.job.output.value.class"),
            keyConverter=keyConverter, valueConverter=valueConverter, conf=conf,
        )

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

    PACKAGE_EXTENSIONS = (".zip", ".egg", ".jar")
    _active = None
    _system_properties = {}

    def __init__(self, spark):
        import sys
        import time

        cloudpickle.register_pickle_by_value(sys.modules[__name__])
        _install_accumulator_metrics()
        self._spark = spark
        self.appName = "spark-rust"
        self.master = "spark-rust"
        self.defaultParallelism = 2
        self.startTime = int(time.time() * 1000)
        self._local_properties = {}
        self._files = []
        self._archives = []
        SparkContext._active = self

    # Application facts, configuration and properties.
    @property
    def version(self):
        return self._spark.version

    @property
    def applicationId(self):
        return f"local-{self.startTime}"

    @property
    def defaultMinPartitions(self):
        return min(self.defaultParallelism, 2)

    @property
    def uiWebUrl(self):
        # The Connect server has no Spark UI.
        return None

    @property
    def resources(self):
        # No custom resources (GPUs...) are scheduled here.
        return {}

    @classmethod
    def getOrCreate(cls, conf=None):
        if cls._active is None:
            from pyspark.sql import SparkSession

            return SparkSession.builder.getOrCreate().sparkContext
        return cls._active

    @classmethod
    def setSystemProperty(cls, key, value):
        cls._system_properties[key] = value

    @classmethod
    def getSystemProperty(cls, key):
        return cls._system_properties.get(key)

    def sparkUser(self):
        import getpass
        import os

        return os.environ.get("SPARK_USER") or getpass.getuser()

    def getConf(self):
        from pyspark.conf import SparkConf

        conf = SparkConf(loadDefaults=False)
        conf.set("spark.app.name", self.appName).set("spark.master", self.master)
        conf.set("spark.app.id", self.applicationId)
        for key, value in self._spark.conf.getAll.items() if hasattr(self._spark.conf, "getAll") else ():
            conf.set(key, value)
        return conf

    def setLocalProperty(self, key, value):
        if value is None:
            self._local_properties.pop(key, None)
        else:
            self._local_properties[key] = value

    def getLocalProperty(self, key):
        return self._local_properties.get(key)

    def setJobDescription(self, value):
        self.setLocalProperty("spark.job.description", value)

    def setInterruptOnCancel(self, interruptOnCancel):
        self.setLocalProperty("spark.job.interruptOnCancel", str(interruptOnCancel).lower())

    # Jobs: groups and tags are Connect operation tags, so cancelling one
    # interrupts the matching operations on the server.
    @staticmethod
    def _group_tag(groupId):
        return "spark-job-group-" + "".join(c if c.isalnum() or c in "-_" else "_" for c in str(groupId))

    def setJobGroup(self, groupId, description, interruptOnCancel=False):
        previous = self.getLocalProperty("spark.jobGroup.id")
        if previous is not None:
            self._spark.removeTag(self._group_tag(previous))
        self.setLocalProperty("spark.jobGroup.id", groupId)
        self.setLocalProperty("spark.job.description", description)
        self.setLocalProperty("spark.job.interruptOnCancel", str(interruptOnCancel).lower())
        self._spark.addTag(self._group_tag(groupId))

    def cancelJobGroup(self, groupId, reason=None):
        self._spark.interruptTag(self._group_tag(groupId))

    def cancelAllJobs(self):
        self._spark.interruptAll()

    def addJobTag(self, tag):
        self._spark.addTag(tag)

    def removeJobTag(self, tag):
        self._spark.removeTag(tag)

    def getJobTags(self):
        group = self.getLocalProperty("spark.jobGroup.id")
        hidden = {self._group_tag(group)} if group is not None else set()
        return set(self._spark.getTags()) - hidden

    def clearJobTags(self):
        group = self.getLocalProperty("spark.jobGroup.id")
        for tag in self.getJobTags():
            self._spark.removeTag(tag)
        if group is None:
            self._spark.clearTags()

    def cancelJobsWithTag(self, tag, reason=None):
        self._spark.interruptTag(tag)

    def statusTracker(self):
        return _StatusTracker()

    # Files shipped to the server (Connect artifacts).
    def addFile(self, path, recursive=False):
        import os

        self._spark.addArtifacts(path, file=True)
        self._files.append("file:" + os.path.abspath(path))

    def addPyFile(self, path):
        self._spark.addArtifacts(path, pyfile=True)

    def addArchive(self, path):
        import os

        self._spark.addArtifacts(path, archive=True)
        self._archives.append("file:" + os.path.abspath(path))

    @property
    def listFiles(self):
        return list(self._files)

    @property
    def listArchives(self):
        return list(self._archives)

    def show_profiles(self):
        from pyspark.errors import PySparkRuntimeError

        raise PySparkRuntimeError(errorClass="INCORRECT_CONF_FOR_PROFILE", messageParameters={})

    def dump_profiles(self, path):
        self.show_profiles()

    def runJob(self, rdd, partitionFunc, partitions=None, allowLocal=False):
        """partitionFunc on the chosen partitions, results in that order."""
        if partitions is None:
            partitions = range(rdd.getNumPartitions())
        wanted = set(partitions)
        tagged = rdd.mapPartitionsWithIndex(
            lambda i, it: ((i, x) for x in partitionFunc(it)) if i in wanted else iter(())
        ).collect()
        by_partition = {}
        for i, x in tagged:
            by_partition.setdefault(i, []).append(x)
        return [x for i in partitions for x in by_partition.get(i, [])]

    def binaryFiles(self, path, minPartitions=None):
        df = self._spark.read.format("binaryFile").load(path).select("path", "content")
        partition_count = _known_dataframe_partition_count(df)

        def run(batches):
            import pandas as pd

            for batch in batches:
                yield pd.DataFrame({"v": [_dumps((p, bytes(c))) for p, c in zip(batch["path"], batch["content"])]})

        return RDD(df.mapInPandas(run, _SCHEMA), self, partition_count)

    def binaryRecords(self, path, recordLength):
        def split(item):
            content = item[1]
            if len(content) % recordLength:
                # Spark's fixed-length reader hits the end mid-record.
                raise EOFError(f"java.io.EOFException: {item[0]} is not a whole number of {recordLength}-byte records")
            return [content[i : i + recordLength] for i in range(0, len(content), recordLength)]

        return self.binaryFiles(path).flatMap(split)

    def setCheckpointDir(self, dirName):
        self._spark.conf.set("spark.rust.checkpoint.dir", dirName)

    def getCheckpointDir(self):
        return self._spark.conf.get("spark.rust.checkpoint.dir", "") or None

    def parallelize(self, c, numSlices=None):
        numSlices = int(numSlices) if numSlices is not None else self.defaultParallelism
        if numSlices <= 0:
            raise ValueError("numSlices must be greater than 0")
        slices = _slices(c, numSlices)
        keys = _placement_keys(numSlices)
        rows = [
            (keys[split], position, _dumps(x))
            for position, (split, x) in enumerate((split, x) for split, items in enumerate(slices) for x in items)
        ]
        if rows:
            df = _placed(self._spark.createDataFrame(rows, "p long, i long, v binary"), numSlices, ("i",))
        else:
            df = self._spark.range(0).selectExpr("CAST(NULL AS BINARY) AS v").repartition(numSlices)
        return RDD(df, self, numSlices)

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

    def _hadoop_rdd(self, path, **options):
        reader = self._spark.read.format(_HADOOP_SOURCE).options(**_hadoop_options(**options))
        df = reader.load(path) if path is not None else reader.load()
        # Resolve through the regular path first: its errors are Spark's
        # exceptions (ClassNotFoundException for a missing key class, ...).
        df.schema
        partition_count = _known_dataframe_partition_count(df)

        def run(batches):
            import pandas as pd

            for batch in batches:
                yield pd.DataFrame(
                    {"v": [_dumps((_hadoop_dec(k), _hadoop_dec(v))) for k, v in zip(batch["key"], batch["value"])]}
                )

        return RDD(df.mapInPandas(run, _SCHEMA), self, partition_count)

    def _min_splits(self, minSplits):
        if minSplits is not None:
            return minSplits
        return getattr(self, "defaultMinPartitions", 2)

    def sequenceFile(self, path, keyClass=None, valueClass=None, keyConverter=None, valueConverter=None,
                     minSplits=None, batchSize=0):
        return self._hadoop_rdd(
            path, api="old", inputFormat="org.apache.hadoop.mapred.SequenceFileInputFormat",
            keyClass=keyClass or "org.apache.hadoop.io.Text", valueClass=valueClass or "org.apache.hadoop.io.Text",
            keyConverter=keyConverter, valueConverter=valueConverter, minPartitions=self._min_splits(minSplits),
        )

    def hadoopFile(self, path, inputFormatClass, keyClass, valueClass, keyConverter=None, valueConverter=None,
                   conf=None, batchSize=0):
        return self._hadoop_rdd(
            path, api="old", inputFormat=inputFormatClass, keyClass=keyClass, valueClass=valueClass,
            keyConverter=keyConverter, valueConverter=valueConverter, conf=conf,
            minPartitions=self._min_splits(None),
        )

    def newAPIHadoopFile(self, path, inputFormatClass, keyClass, valueClass, keyConverter=None,
                         valueConverter=None, conf=None, batchSize=0):
        return self._hadoop_rdd(
            path, api="new", inputFormat=inputFormatClass, keyClass=keyClass, valueClass=valueClass,
            keyConverter=keyConverter, valueConverter=valueConverter, conf=conf,
        )

    def hadoopRDD(self, inputFormatClass, keyClass, valueClass, keyConverter=None, valueConverter=None,
                  conf=None, batchSize=0):
        return self._hadoop_rdd(
            None, api="old", inputFormat=inputFormatClass, keyClass=keyClass, valueClass=valueClass,
            keyConverter=keyConverter, valueConverter=valueConverter, conf=conf,
            minPartitions=self._min_splits(None),
        )

    def newAPIHadoopRDD(self, inputFormatClass, keyClass, valueClass, keyConverter=None, valueConverter=None,
                        conf=None, batchSize=0):
        return self._hadoop_rdd(
            None, api="new", inputFormat=inputFormatClass, keyClass=keyClass, valueClass=valueClass,
            keyConverter=keyConverter, valueConverter=valueConverter, conf=conf,
        )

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

    def stop(self):
        self._spark.stop()


class RDDBarrier:
    """rdd.barrier(): every partition runs at once and may sync through
    BarrierTaskContext. The server's Python workers run on one host, so
    barrier()/allGather() meet in a shared temporary directory."""

    def __init__(self, rdd):
        self.rdd = rdd

    def mapPartitions(self, f, preservesPartitioning=False):
        return self.mapPartitionsWithIndex(lambda _, it: f(it), preservesPartitioning)

    def mapPartitionsWithIndex(self, f, preservesPartitioning=False):
        import uuid

        rdd = self.rdd
        slots = rdd.context.defaultParallelism
        token = uuid.uuid4().hex

        def run(index, it):
            _enter_barrier(index, partitions[0], token)
            return f(index, it)

        partitions = [None]
        result = rdd.mapPartitionsWithIndex(run, preservesPartitioning)
        builder = result._builder

        def checked():
            count = rdd.getNumPartitions()
            if count > slots:
                raise RuntimeError(
                    "org.apache.spark.scheduler.BarrierJobSlotsNumberCheckFailed: [SPARK-24819]: Barrier "
                    "execution mode does not allow run a barrier stage that requires more slots than the total "
                    "number of slots in the cluster currently. Please init a new cluster with more resources(e.g. "
                    "CPU, GPU) or repartition the input RDD(s) to reduce the number of slots required to run this "
                    "barrier stage."
                )
            partitions[0] = count
            return builder()

        result._builder = checked
        return result


def _enter_barrier(index, count, token):
    """Install a BarrierTaskContext for this worker's partition."""
    import os
    import tempfile
    import time

    from pyspark.taskcontext import BarrierTaskContext, BarrierTaskInfo, TaskContext

    directory = os.path.join(tempfile.gettempdir(), "spark-rust-barrier-" + token)
    os.makedirs(directory, exist_ok=True)

    class _Context(BarrierTaskContext):
        _epoch = 0

        def _gather(self, message):
            # ponytail: polling rendezvous on one host; a cluster would need
            # a server-side coordinator. Files stay until the temp dir is cleaned.
            epoch = os.path.join(directory, str(self._epoch))
            self._epoch += 1
            os.makedirs(epoch, exist_ok=True)
            staged = os.path.join(epoch, f".{index}")
            with open(staged, "w", encoding="utf-8") as out:
                out.write(message)
            os.replace(staged, os.path.join(epoch, str(index)))
            deadline = time.monotonic() + 365 * 24 * 3600
            while sum(1 for name in os.listdir(epoch) if not name.startswith(".")) < count:
                if time.monotonic() > deadline:
                    raise RuntimeError("barrier() timed out")
                time.sleep(0.005)
            messages = []
            for i in range(count):
                with open(os.path.join(epoch, str(i)), encoding="utf-8") as source:
                    messages.append(source.read())
            return messages

        def barrier(self):
            self._gather("")

        def allGather(self, message=""):
            if not isinstance(message, str):
                raise TypeError("Argument `message` must be of type `str`")
            return self._gather(message)

        def getTaskInfos(self):
            return [BarrierTaskInfo("localhost") for _ in range(count)]

    _Context.__name__ = _Context.__qualname__ = "BarrierTaskContext"
    context = object.__new__(_Context)
    context._partitionId = index
    context._stageId = 0
    context._attemptNumber = 0
    context._taskAttemptId = index
    context._localProperties = {}
    context._resources = {}
    context._cpus = 1
    TaskContext._taskContext = BarrierTaskContext._taskContext = context


class _StatusTracker:
    """No Spark scheduler state is visible through Connect."""

    def getJobIdsForGroup(self, jobGroup=None):
        return []

    def getJobIdsForTag(self, jobTag):
        return []

    def getActiveStageIds(self):
        return []

    def getActiveJobsIds(self):
        return []

    def getJobInfo(self, jobId):
        return None

    def getStageInfo(self, stageId):
        return None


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
