"""Accumulator event identity and legacy payload regression; no server required."""
import unittest

import pandas as pd
import spark_rust_rdd as rdd


class AccumulatorEventsTest(unittest.TestCase):
    def test_cached_events_apply_once_and_legacy_payloads_remain_readable(self):
        previous_trust = rdd._TRUST_SERVER
        aid = "event-protocol-test"
        previous = rdd._DRIVER_ACCUMULATORS.get(aid)
        try:
            for trusted in (False, True):
                with self.subTest(trust_server=trusted):
                    rdd._TRUST_SERVER = trusted
                    accumulator = rdd.Accumulator(aid, 0, rdd._AddingParam())
                    rdd._DRIVER_ACCUMULATORS[aid] = accumulator

                    def apply(payload):
                        value = rdd._ACC + rdd._dumps(payload)
                        if not trusted:
                            encoded = rdd._encode_batches(iter([pd.DataFrame({"v": [value]})]))
                            value = next(encoded).v.iloc[0]
                        rdd.RDD._client_value(value).apply()

                    apply(("event1", {aid: 3}))
                    apply(("event1", {aid: 3}))
                    self.assertEqual(accumulator.value, 3)
                    apply(("event2", {aid: 2}))
                    self.assertEqual(accumulator.value, 5)
                    apply({aid: 1})  # Persisted format from before event identities.
                    self.assertEqual(accumulator.value, 6)
        finally:
            rdd._TRUST_SERVER = previous_trust
            if previous is None:
                rdd._DRIVER_ACCUMULATORS.pop(aid, None)
            else:
                rdd._DRIVER_ACCUMULATORS[aid] = previous

    def test_dataframe_metrics_commit_only_after_successful_stream_completion(self):
        from types import SimpleNamespace
        from pyspark.sql.connect.client import SparkConnectClient
        from pyspark.sql.connect import proto
        name = "_execute_and_fetch_as_iterator"
        original = getattr(SparkConnectClient, name)
        aid = "metric-protocol-test"
        previous = rdd._DRIVER_ACCUMULATORS.get(aid)
        accumulator = rdd.Accumulator(aid, 0, rdd._AddingParam())
        rdd._DRIVER_ACCUMULATORS[aid] = accumulator
        payload = rdd._update_json(rdd._ACC + rdd._dumps(("metric-event", {aid: 3})))
        metric = SimpleNamespace(name="__spark_rust_rdd_accumulators_v1__", metrics=[proto.Expression.Literal(string=payload)])
        ordinary = SimpleNamespace(name="ordinary_observation", metrics=[])
        try:
            def successful(client):
                yield metric
                yield ordinary
            setattr(SparkConnectClient, name, successful)
            rdd._install_accumulator_metrics()
            wrapped = getattr(SparkConnectClient, name)
            rdd._install_accumulator_metrics()
            self.assertIs(wrapped, getattr(SparkConnectClient, name))
            iterator = wrapped(None)
            self.assertIs(next(iterator), ordinary)
            self.assertEqual(accumulator.value, 0)
            with self.assertRaises(StopIteration):
                next(iterator)
            self.assertEqual(accumulator.value, 3)

            accumulator._value = 0
            accumulator._applied_events.clear()
            def failed(client):
                yield metric
                raise RuntimeError("failed action")
            setattr(SparkConnectClient, name, failed)
            rdd._install_accumulator_metrics()
            with self.assertRaisesRegex(RuntimeError, "failed action"):
                list(getattr(SparkConnectClient, name)(None))
            self.assertEqual(accumulator.value, 0)

            setattr(SparkConnectClient, name, successful)
            rdd._install_accumulator_metrics()
            iterator = getattr(SparkConnectClient, name)(None)
            next(iterator)
            iterator.close()
            self.assertEqual(accumulator.value, 0)
        finally:
            setattr(SparkConnectClient, name, original)
            if previous is None:
                rdd._DRIVER_ACCUMULATORS.pop(aid, None)
            else:
                rdd._DRIVER_ACCUMULATORS[aid] = previous

    def test_concurrent_metric_updates_serialize_custom_accumulator_parameters(self):
        import time
        from concurrent.futures import ThreadPoolExecutor

        class SlowParam(rdd.AccumulatorParam):
            def zero(self, value):
                return 0
            def addInPlace(self, left, right):
                time.sleep(0.001)
                return left + right

        aid = "concurrent-metric-test"
        previous = rdd._DRIVER_ACCUMULATORS.get(aid)
        accumulator = rdd.Accumulator(aid, 0, SlowParam())
        rdd._DRIVER_ACCUMULATORS[aid] = accumulator
        try:
            def apply(index):
                rdd._Updates({aid: 1}, "event-" + str(index)).apply()
            with ThreadPoolExecutor(max_workers=4) as executor:
                list(executor.map(apply, list(range(32)) * 2))
            self.assertEqual(accumulator.value, 32)
        finally:
            if previous is None:
                rdd._DRIVER_ACCUMULATORS.pop(aid, None)
            else:
                rdd._DRIVER_ACCUMULATORS[aid] = previous

    def test_pickled_metric_controls_require_explicit_trust(self):
        previous = rdd._TRUST_SERVER
        try:
            rdd._TRUST_SERVER = True
            payload = rdd._update_json(rdd._ACC + rdd._dumps(("trusted", {"aid": {1, 2}})))
            parsed = rdd._safe_client_value(payload)
            self.assertEqual(parsed.deltas, {"aid": {1, 2}})
            rdd._TRUST_SERVER = False
            with self.assertRaisesRegex(ValueError, "trust_server=True"):
                rdd._safe_client_value(payload)
        finally:
            rdd._TRUST_SERVER = previous

    def test_new_worker_deltas_get_distinct_events_and_are_drained(self):
        registry = rdd._acc_registry()
        previous = dict(registry)
        registry.clear()
        try:
            worker = rdd.Accumulator("worker-events", 0, rdd._AddingParam(), driver=False)
            sink = []
            worker.add(3)
            rdd._drain(sink)
            worker.add(2)
            rdd._drain(sink)
            rdd._drain(sink)
            self.assertEqual(len(sink), 2)
            first_event, first = rdd._update_payload(sink[0])
            second_event, second = rdd._update_payload(sink[1])
            self.assertNotEqual(first_event, second_event)
            self.assertEqual(first, {"worker-events": 3})
            self.assertEqual(second, {"worker-events": 2})
            self.assertFalse(registry)
        finally:
            registry.clear()
            registry.update(previous)


if __name__ == "__main__":
    unittest.main()
