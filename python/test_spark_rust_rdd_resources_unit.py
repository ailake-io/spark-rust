"""RDD job-group and resource-profile methods as Spark local mode; no server required."""
import unittest
import warnings

import spark_rust_rdd as rdd
from pyspark.resource import ExecutorResourceRequests, ResourceProfileBuilder, TaskResourceRequests


class _Context:
    def __init__(self):
        self.groups = []

    def setJobGroup(self, groupId, description, interruptOnCancel=False):
        self.groups.append((groupId, description, interruptOnCancel))


class _Rows(rdd.RDD):
    def collect(self):
        return [1, 2, 3]


class ResourceProfileTest(unittest.TestCase):
    def test_collect_with_job_group_warns_and_collects(self):
        context = _Context()
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            self.assertEqual(_Rows(None, context).collectWithJobGroup("g", "d"), [1, 2, 3])
        self.assertEqual(context.groups, [("g", "d", False)])
        self.assertTrue(any(w.category is FutureWarning and "Deprecated in 3.1" in str(w.message) for w in caught))

    def test_with_resources_records_the_profile_then_refuses_like_local_spark(self):
        r = _Rows(None, _Context())
        self.assertIsNone(r.getResourceProfile())
        task = ResourceProfileBuilder().require(TaskResourceRequests().cpus(1)).build
        with self.assertRaisesRegex(RuntimeError, "TaskResourceProfiles are only supported"):
            r.withResources(task)
        self.assertIs(r.getResourceProfile(), task)
        executor = ResourceProfileBuilder().require(ExecutorResourceRequests().cores(1)).build
        with self.assertRaisesRegex(RuntimeError, "ResourceProfiles are only supported on YARN"):
            r.withResources(executor)


if __name__ == "__main__":
    unittest.main()
