"""RDD API for Spark Connect clients of spark-rust.

Spark Connect has no SparkContext or RDD. This module adds the common part
of that API on top of DataFrames: every RDD is a DataFrame with one binary
column of pickled Python objects, and transformations run as mapInPandas
callbacks on the workers, so the work stays distributed.

    import spark_rust_rdd
    spark_rust_rdd.install()          # adds spark.sparkContext and df.rdd
    sc = spark.sparkContext
    sc.parallelize(range(10), 4).map(lambda x: x * x).filter(lambda x: x % 2).sum()

Covered: parallelize, range, textFile, wholeTextFiles, emptyRDD, union,
broadcast, accumulator; map, flatMap, filter, mapPartitions(WithIndex is
not), glom, partitionBy, distinct, union, cartesian, zipWithIndex, keyBy,
keys, values, mapValues,
flatMapValues, reduceByKey, groupByKey, aggregateByKey, foldByKey,
combineByKey, countByKey, countByValue, sortBy, sortByKey, join,
leftOuterJoin, rightOuterJoin, fullOuterJoin, cogroup, subtractByKey,
subtract, intersection, repartition, coalesce, collect, collectAsMap,
count, take, first, top, takeOrdered, reduce, fold, aggregate, sum, min,
max, mean, isEmpty, foreach, foreachPartition, toDF, saveAsTextFile,
cache/persist (no-ops), getNumPartitions.

Not covered: mapPartitionsWithIndex, Hadoop input/output formats,
checkpointing, and anything that relies on partition numbers.
partitionBy(n, func) keeps keys with the same func(key) % n together in one
partition (partition numbers themselves are not exposed). sortBy is a
distributed range sort, as in Spark: one sampling pass, then each range is
sorted on a worker.

Accumulator updates made on the workers travel with the data and are
applied when an RDD action (collect, count, reduce, foreach, ...) finishes;
take/first/isEmpty, toDF and saveAsTextFile do not apply them, and updates
made before a cartesian are dropped.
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


def _encode_batches(batches):
    import json

    import pandas as pd

    def encode(b):
        if b[:4] == _ACC:
            return json.dumps({"$acc": [[aid, _to_safe(d)] for aid, d in _loads(b[4:]).items()]})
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
        sink.append(_ACC + _dumps(deltas))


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


class Accumulator:
    """`sc.accumulator(value)`: workers add, the driver reads `.value`."""

    def __init__(self, aid, value, accum_param, driver=True):
        self.aid = aid
        self._value = value
        self.accum_param = accum_param
        self._driver = driver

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

    def __init__(self, deltas):
        self.deltas = deltas

    def apply(self):
        for aid, delta in self.deltas.items():
            acc = _DRIVER_ACCUMULATORS.get(aid)
            if acc is not None:
                acc._value = acc.accum_param.addInPlace(acc._value, delta)


class Broadcast:
    """`sc.broadcast(value)`: shipped inside the closures that use it."""

    def __init__(self, value):
        self.value = value

    def unpersist(self, blocking=False):
        pass

    destroy = unpersist


class RDD:
    def __init__(self, df, sc):
        self._df = df
        self.context = sc

    # -- transformations --------------------------------------------------

    def mapPartitions(self, f, preservesPartitioning=False):
        def run(batches):
            sink = []

            def rows():
                for x in f(_values(batches, sink)):
                    yield (_dumps(x),)
                _drain(sink)
                for update in sink:
                    yield (update,)

            return _chunks(rows(), ["v"])

        return RDD(self._df.mapInPandas(run, _SCHEMA), self.context)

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
        return RDD(self._df.unionAll(other._df), self.context)

    def repartition(self, numPartitions):
        return RDD(self._df.repartition(numPartitions), self.context)

    def coalesce(self, numPartitions, shuffle=False):
        return RDD(self._df.coalesce(numPartitions), self.context)

    def cache(self):
        return self

    persist = cache

    def unpersist(self, blocking=False):
        return self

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

        df = self._df.mapInPandas(run, "p long, v binary").repartition(numPartitions, "p").select("v")
        return RDD(df, self.context)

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

        grouped = self._keyed().groupBy("k").agg(F.collect_list("v").alias("vs"))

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

        return RDD(grouped.mapInPandas(run, _SCHEMA), self.context)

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
        return RDD(
            self._df.withColumnRenamed("v", "a").crossJoin(other._df.withColumnRenamed("v", "b"))
            .mapInPandas(_cartesian_pairs, _SCHEMA),
            self.context,
        )

    def zipWithIndex(self):
        # ponytail: indexes on the driver; a distributed version needs per-partition counts.
        return self.context.parallelize(list(enumerate(self.collect()))).map(lambda iv: (iv[1], iv[0]))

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

        df = (
            self._df.mapInPandas(tag, "r long, v binary")
            .repartition(ranges, "r")
            .mapInPandas(sort_ranges, "r long, i long, v binary")
            .orderBy("r", "i")
            .select("v")
        )
        return RDD(df, self.context)

    def sortByKey(self, ascending=True, numPartitions=None, keyfunc=lambda x: x):
        return self.sortBy(lambda kv: keyfunc(kv[0]), ascending)

    # -- actions ----------------------------------------------------------

    def _for_client(self):
        return self._df if _TRUST_SERVER else self._df.mapInPandas(_encode_batches, "v string")

    @staticmethod
    def _client_value(data):
        if _TRUST_SERVER:
            return _Updates(_loads(data[4:])) if data[:4] == _ACC else _loads(data)
        import json

        value = json.loads(data)
        if isinstance(value, dict) and "$acc" in value:
            return _Updates({aid: _from_safe(d) for aid, d in value["$acc"]})
        return _from_safe(value)

    def collect(self):
        out = []
        for r in self._for_client().collect():
            value = self._client_value(r.v)
            if isinstance(value, _Updates):
                value.apply()
            else:
                out.append(value)
        return out

    def toLocalIterator(self, prefetchPartitions=False):
        return iter(self.collect())

    def collectAsMap(self):
        return dict(self.collect())

    def count(self):
        return sum(self.mapPartitions(lambda it: [sum(1 for _ in it)]).collect())

    def isEmpty(self):
        return not self.take(1)

    def take(self, num):
        rows = self._for_client().take(num)
        values = [v for v in map(self._client_value, (r.v for r in rows)) if not isinstance(v, _Updates)]
        if len(values) < num and len(values) < len(rows):
            # Accumulator rows took slots; read everything instead.
            return self.collect()[:num]
        return values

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
        # ponytail: Spark Connect does not expose partition counts.
        return 1

    def saveAsTextFile(self, path, compressionCodecClass=None):
        self.toTextDF().write.text(path)

    def toTextDF(self):
        def run(batches):
            return _chunks(((str(x),) for x in _values(batches, [])), ["value"])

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
            inferred = spark.createDataFrame([], schema).schema
        else:
            inferred = schema
        names = inferred.fieldNames()

        def run(batches):
            def rows():
                for item in _values(batches, []):
                    if isinstance(item, dict):
                        yield [item.get(n) for n in names]
                    elif isinstance(item, (tuple, list)):
                        yield list(item)
                    else:
                        yield [item]

            return _chunks(rows(), names)

        return self._df.mapInPandas(run, inferred)


def _cartesian_pairs(batches):
    import pandas as pd

    for batch in batches:
        pairs = [(a, b) for a, b in zip(batch["a"], batch["b"]) if a[:4] != _ACC and b[:4] != _ACC]
        if pairs:
            yield pd.DataFrame({"v": [_dumps((_loads(a), _loads(b))) for a, b in pairs]})


class SparkContext:
    """The parts of SparkContext that make sense over Spark Connect."""

    def __init__(self, spark):
        self._spark = spark
        self.appName = "spark-rust"
        self.master = "spark-rust"
        self.defaultParallelism = 2

    def parallelize(self, c, numSlices=None):
        rows = [(_dumps(x),) for x in c]
        if rows:
            df = self._spark.createDataFrame(rows, _SCHEMA)
        else:
            df = self._spark.range(0).selectExpr("CAST(NULL AS BINARY) AS v")
        return RDD(df.repartition(numSlices) if numSlices else df, self)

    def range(self, start, end=None, step=1, numSlices=None):
        if end is None:
            start, end = 0, start
        df = self._spark.range(start, end, step, numSlices)

        def run(batches):
            import pandas as pd

            for batch in batches:
                yield pd.DataFrame({"v": [_dumps(int(i)) for i in batch["id"]]})

        return RDD(df.mapInPandas(run, _SCHEMA), self)

    def emptyRDD(self):
        return self.parallelize([])

    def textFile(self, name, minPartitions=None, use_unicode=True):
        return self._text(self._spark.read.text(name), "value")

    def wholeTextFiles(self, path, minPartitions=None, use_unicode=True):
        from pyspark.sql import functions as F

        df = self._spark.read.text(path, wholetext=True).select(F.input_file_name().alias("p"), "value")

        def run(batches):
            import pandas as pd

            for batch in batches:
                yield pd.DataFrame({"v": [_dumps((p, t)) for p, t in zip(batch["p"], batch["value"])]})

        return RDD(df.mapInPandas(run, _SCHEMA), self)

    def _text(self, df, column):
        def run(batches):
            import pandas as pd

            for batch in batches:
                yield pd.DataFrame({"v": [_dumps(t) for t in batch[column]]})

        return RDD(df.mapInPandas(run, _SCHEMA), self)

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

    return RDD(df.mapInPandas(run, _SCHEMA), SparkContext(df.sparkSession))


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

    SparkSession.sparkContext = property(spark_context)
    DataFrame.rdd = property(_dataframe_rdd)
