"""Local Broadcast state and snapshot regression tests; no server required."""
import pickle
import unittest

import spark_rust_rdd as rdd


class BroadcastLifecycleTest(unittest.TestCase):
    def test_original_and_driver_cache_do_not_change_transport_snapshot(self):
        original = {"items": [1]}
        broadcast = rdd.Broadcast(original)
        original["items"].append(2)
        self.assertEqual(broadcast.value, {"items": [1]})
        cached = broadcast.value
        cached["items"].append(3)
        self.assertIs(broadcast.value, cached)
        worker = pickle.loads(pickle.dumps(broadcast))
        self.assertEqual(worker.value, {"items": [1]})
        with self.assertRaises(AttributeError):
            broadcast.value = {}

    def test_unpersist_keeps_driver_and_transport_available(self):
        broadcast = rdd.Broadcast([1, 2])
        cached = broadcast.value
        for blocking in (False, True):
            self.assertIsNone(broadcast.unpersist(blocking=blocking))
            self.assertIs(broadcast.value, cached)
            worker = pickle.loads(pickle.dumps(broadcast))
            self.assertEqual(worker.value, [1, 2])

    def test_destroy_rejects_reuse_but_preserves_loaded_driver_value(self):
        broadcast = rdd.Broadcast([1])
        cached = broadcast.value
        self.assertIsNone(broadcast.destroy(blocking=True))
        self.assertIs(broadcast.value, cached)
        for operation in (broadcast.destroy, broadcast.unpersist, lambda: pickle.dumps(broadcast)):
            with self.assertRaises(Exception) as raised:
                operation()
            self.assertEqual(raised.exception.getCondition(), "INVALID_BROADCAST_OPERATION")
        cold = rdd.Broadcast([9])
        cold.destroy()
        with self.assertRaises(FileNotFoundError):
            _ = cold.value

    def test_worker_rejects_driver_only_operations_with_spark_condition(self):
        worker = pickle.loads(pickle.dumps(rdd.Broadcast(None)))
        self.assertIsNone(worker.value)
        for operation, label in ((worker.unpersist, "unpersisted"),
                                 (worker.destroy, "destroyed"),
                                 (lambda: pickle.dumps(worker), "serialized")):
            with self.assertRaises(Exception) as raised:
                operation()
            self.assertEqual(raised.exception.getCondition(), "INVALID_BROADCAST_OPERATION")
            self.assertEqual(raised.exception.getMessageParameters(), {"operation": label})

    def test_creation_rejects_values_that_standard_pickle_cannot_serialize(self):
        with self.assertRaises(pickle.PickleError):
            rdd.Broadcast(lambda value: value)


if __name__ == "__main__":
    unittest.main()
