import unittest
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from orchestera.spark.quota_check import (
    executor_request,
    find_shortfalls,
    parse_spark_memory_mib,
    warn_if_over_quota,
)


def quota(hard, used, name="node-config"):
    return SimpleNamespace(
        metadata=SimpleNamespace(name=name),
        status=SimpleNamespace(hard=hard, used=used),
    )


# The workspace from the bug report: 12 CPU / 24Gi, and the notebook, Spark
# History and its MCP server already hold 5 CPU and 9Gi.
WORKSPACE = quota(
    hard={"limits.cpu": "12", "limits.memory": "24Gi"},
    used={"limits.cpu": "5", "limits.memory": "9Gi"},
)


class ExecutorRequestTests(unittest.TestCase):
    def test_spark_memory_sizes(self):
        self.assertEqual(parse_spark_memory_mib("1500m"), Decimal(1500))
        self.assertEqual(parse_spark_memory_mib("3g"), Decimal(3072))
        self.assertEqual(parse_spark_memory_mib("2048"), Decimal(2048))
        self.assertEqual(parse_spark_memory_mib("1GB"), Decimal(1024))
        with self.assertRaises(ValueError):
            parse_spark_memory_mib("lots")

    def test_pod_size_matches_what_spark_asks_kubernetes_for(self):
        # 3g heap + max(384Mi, 10%) overhead = 3456Mi, as seen on the cluster.
        request = executor_request(
            executor_instances=4,
            executor_cores=2,
            executor_memory="3g",
            spark_conf={"spark.kubernetes.executor.limit.cores": "2"},
        )
        self.assertEqual(request.memory_mib, Decimal(3456))
        self.assertEqual(request.total("limits.cpu"), Decimal(8))
        self.assertEqual(request.total("requests.cpu"), Decimal(8))

    def test_caller_spark_conf_wins_over_constructor_arguments(self):
        request = executor_request(
            executor_instances=4,
            executor_cores=2,
            executor_memory="3g",
            spark_conf={
                "spark.executor.instances": "2",
                "spark.kubernetes.executor.limit.cores": "3",
                "spark.executor.memoryOverhead": "1g",
            },
        )
        self.assertEqual(request.instances, 2)
        self.assertEqual(request.total("limits.cpu"), Decimal(6))
        self.assertEqual(request.memory_mib, Decimal(4096))

    def test_legacy_kubernetes_overhead_factor_is_used(self):
        # Spark 3.5 reads spark.kubernetes.memoryOverheadFactor when
        # spark.executor.memoryOverheadFactor is not set.
        request = executor_request(
            executor_instances=1,
            executor_cores=1,
            executor_memory="4g",
            spark_conf={"spark.kubernetes.memoryOverheadFactor": "0.4"},
        )
        self.assertEqual(request.memory_mib, Decimal(4096 + 1638))

    def test_executor_overhead_factor_wins_over_the_legacy_factor(self):
        request = executor_request(
            executor_instances=1,
            executor_cores=1,
            executor_memory="4g",
            spark_conf={
                "spark.executor.memoryOverheadFactor": "0.25",
                "spark.kubernetes.memoryOverheadFactor": "0.4",
            },
        )
        self.assertEqual(request.memory_mib, Decimal(4096 + 1024))


class FindShortfallsTests(unittest.TestCase):
    def test_reported_case_is_over_the_cpu_quota(self):
        request = executor_request(
            executor_instances=4,
            executor_cores=2,
            executor_memory="3g",
            spark_conf={},
        )
        shortfalls = find_shortfalls(request, [WORKSPACE])
        self.assertEqual([s.resource for s in shortfalls], ["limits.cpu"])
        self.assertEqual(shortfalls[0].requested, Decimal(8))
        self.assertEqual(shortfalls[0].free, Decimal(7))

    def test_a_session_that_fits_has_no_shortfall(self):
        request = executor_request(
            executor_instances=4,
            executor_cores=1,
            executor_memory="1500m",
            spark_conf={},
        )
        self.assertEqual(find_shortfalls(request, [WORKSPACE]), [])

    def test_quota_resources_spark_does_not_use_are_ignored(self):
        request = executor_request(
            executor_instances=1, executor_cores=1, executor_memory="1g", spark_conf={}
        )
        other = quota(hard={"services": "1"}, used={"services": "1"})
        self.assertEqual(find_shortfalls(request, [other]), [])


class WarnIfOverQuotaTests(unittest.TestCase):
    def _api_returning(self, quotas):
        api = MagicMock()
        api.list_namespaced_resource_quota.return_value = SimpleNamespace(items=quotas)
        return api

    def test_logs_one_warning_with_the_numbers(self):
        request = executor_request(
            executor_instances=4, executor_cores=2, executor_memory="3g", spark_conf={}
        )
        with (
            patch("kubernetes.config.load_incluster_config"),
            patch(
                "kubernetes.client.CoreV1Api",
                return_value=self._api_returning([WORKSPACE]),
            ),
            self.assertLogs("orchestera.spark.quota_check", "WARNING") as logs,
        ):
            message = warn_if_over_quota("tenant-a", request)

        self.assertEqual(len(logs.records), 1)
        assert message is not None
        self.assertIn("limits.cpu: executors need 8 (4 x 2), free 7", message)
        self.assertIn("quota 12, other pods use 5", message)
        self.assertIn("Room for 3 executor(s)", message)

    def test_no_warning_when_it_fits(self):
        request = executor_request(
            executor_instances=1, executor_cores=1, executor_memory="1g", spark_conf={}
        )
        with (
            patch("kubernetes.config.load_incluster_config"),
            patch(
                "kubernetes.client.CoreV1Api",
                return_value=self._api_returning([WORKSPACE]),
            ),
        ):
            self.assertIsNone(warn_if_over_quota("tenant-a", request))

    def test_an_unreadable_quota_never_blocks_the_session(self):
        from kubernetes.client.exceptions import ApiException

        api = MagicMock()
        api.list_namespaced_resource_quota.side_effect = ApiException(status=403)
        request = executor_request(
            executor_instances=4, executor_cores=2, executor_memory="3g", spark_conf={}
        )
        with (
            patch("kubernetes.config.load_incluster_config"),
            patch("kubernetes.client.CoreV1Api", return_value=api),
        ):
            self.assertIsNone(warn_if_over_quota("tenant-a", request))

    def test_outside_a_cluster_the_check_is_skipped(self):
        request = executor_request(
            executor_instances=4, executor_cores=2, executor_memory="3g", spark_conf={}
        )
        self.assertIsNone(warn_if_over_quota("tenant-a", request))


if __name__ == "__main__":
    unittest.main()
