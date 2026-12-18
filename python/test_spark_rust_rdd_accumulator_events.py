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
