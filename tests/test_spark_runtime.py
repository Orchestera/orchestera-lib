import json
import os
import re
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import ClassVar
from unittest.mock import patch

import yaml

from orchestera.kubernetes.pod_spec_builder import (
    build_driver_pod_spec,
    build_executor_pod_spec,
)
from orchestera.spark.session import (
    OrchesteraSparkSession,
    default_executor_memory_overhead,
    get_kubernetes_host_addr,
    resolve_executor_memory_overhead,
    stop_active_spark,
)


class RecordingBuilder:
    def __init__(self):
        self.configurations = {}
        self.spark = SimpleNamespace(stop=lambda: None)

    def appName(self, value):
        self.configurations["appName"] = value
        return self

    def master(self, value):
        self.configurations["master"] = value
        return self

    def config(self, key, value):
        self.configurations[key] = value
        return self

    def getOrCreate(self):
        return self.spark


class PodSpecBuilderTests(unittest.TestCase):
    def test_driver_defaults_do_not_assume_registry_account_or_placement(self):
        pod = build_driver_pod_spec(
            application_name="job",
            image="ghcr.io/orchestera/docker-images/spark@sha256:" + "a" * 64,
            memory_request="1Gi",
            cpu_request="1",
            in_cluster=True,
            namespace="tenant-a",
        )

        spec = pod.spec
        assert spec is not None
        self.assertIsNone(spec.service_account_name)
        self.assertIsNone(spec.image_pull_secrets)
        self.assertIsNone(spec.node_selector)
        self.assertIsNone(spec.tolerations)

    def test_executor_uses_explicit_tenant_placement(self):
        pod = build_executor_pod_spec(
            application_name="job",
            in_cluster=True,
            namespace="tenant-a",
            service_account_name="workload",
            node_selector={"karpenter.sh/nodepool": "tenant-a"},
            tolerations=[
                {
                    "key": "orchestera.com/namespace",
                    "operator": "Equal",
                    "value": "tenant-a",
                    "effect": "NoSchedule",
                }
            ],
            python_executable="/opt/venv/bin/python",
        )

        spec = pod["spec"]
        self.assertEqual(spec["serviceAccountName"], "workload")
        self.assertEqual(spec["nodeSelector"], {"karpenter.sh/nodepool": "tenant-a"})
        self.assertEqual(spec["tolerations"][0]["value"], "tenant-a")
        self.assertEqual(
            spec["containers"][0]["env"][1],
            {"name": "PYSPARK_PYTHON", "value": "/opt/venv/bin/python"},
        )

    def test_executor_template_passes_pod_security_restricted(self):
        # Tenant namespaces enforce Pod Security `restricted`; an executor
        # template without these fields is rejected before Spark sees a pod.
        pod = build_executor_pod_spec(
            application_name="job", in_cluster=True, namespace="tenant-a"
        )

        spec = pod["spec"]
        self.assertEqual(
            spec["securityContext"],
            {
                "runAsNonRoot": True,
                "runAsUser": 185,
                "runAsGroup": 185,
                "seccompProfile": {"type": "RuntimeDefault"},
            },
        )
        self.assertEqual(
            spec["containers"][0]["securityContext"],
            {"allowPrivilegeEscalation": False, "capabilities": {"drop": ["ALL"]}},
        )

    def test_executor_and_driver_are_kept_off_karpenter_consolidation(self):
        executor = build_executor_pod_spec(
            application_name="job", in_cluster=True, namespace="tenant-a"
        )
        driver = build_driver_pod_spec(
            application_name="job",
            image="ghcr.io/orchestera/docker-images/spark@sha256:" + "a" * 64,
            memory_request="1Gi",
            cpu_request="1",
            in_cluster=True,
            namespace="tenant-a",
        )

        self.assertEqual(
            executor["metadata"]["annotations"],
            {"karpenter.sh/do-not-disrupt": "true"},
        )
        assert driver.metadata is not None
        self.assertEqual(
            driver.metadata.annotations, {"karpenter.sh/do-not-disrupt": "true"}
        )

    def test_driver_passes_pod_security_restricted(self):
        pod = build_driver_pod_spec(
            application_name="job",
            image="ghcr.io/orchestera/docker-images/spark@sha256:" + "a" * 64,
            memory_request="1Gi",
            cpu_request="1",
            in_cluster=True,
            namespace="tenant-a",
        )

        spec = pod.spec
        assert spec is not None and spec.security_context is not None
        self.assertTrue(spec.security_context.run_as_non_root)
        self.assertEqual(spec.security_context.run_as_user, 185)
        self.assertEqual(spec.security_context.seccomp_profile.type, "RuntimeDefault")
        container_context = spec.containers[0].security_context
        self.assertFalse(container_context.allow_privilege_escalation)
        self.assertEqual(container_context.capabilities.drop, ["ALL"])


class SparkSessionTests(unittest.TestCase):
    def test_missing_cluster_endpoint_fails_clearly(self):
        with (
            patch.dict(os.environ, {}, clear=True),
            self.assertRaisesRegex(ValueError, "KUBERNETES_SERVICE_HOST"),
        ):
            get_kubernetes_host_addr()

    def test_missing_executor_image_fails_before_creating_spark(self):
        with (
            patch.dict(
                os.environ,
                {
                    "KUBERNETES_SERVICE_HOST": "kubernetes.default.svc",
                    "KUBERNETES_SERVICE_PORT": "443",
                    "ORCH_SPARK_K8S_NAMESPACE": "tenant-a",
                },
                clear=True,
            ),
            self.assertRaisesRegex(ValueError, "ORCH_SPARK_K8S_CONTAINER_IMAGE"),
        ):
            OrchesteraSparkSession(
                app_name="smoke",
                executor_instances=1,
                executor_cores=1,
                executor_memory="512m",
            ).__enter__()

    def test_session_uses_notebook_image_digest_and_tenant_workload_settings(self):
        builder = RecordingBuilder()
        environment = {
            "KUBERNETES_SERVICE_HOST": "kubernetes.default.svc",
            "KUBERNETES_SERVICE_PORT": "443",
            "ORCH_SPARK_K8S_NAMESPACE": "tenant-a",
            "ORCH_SPARK_K8S_CONTAINER_IMAGE": "ghcr.io/orchestera/docker-images/spark@sha256:"
            + "a" * 64,
            "ORCH_SPARK_K8S_SERVICE_ACCOUNT": "workload",
            "ORCH_SPARK_K8S_NODE_SELECTOR": '{"karpenter.sh/nodepool":"tenant-a"}',
            "ORCH_SPARK_K8S_TOLERATIONS": '[{"key":"orchestera.com/namespace","operator":"Equal","value":"tenant-a","effect":"NoSchedule"}]',
            "SPARK_DRIVER_BIND_ADDRESS": "10.0.0.4",
            "PYSPARK_PYTHON": "/opt/venv/bin/python",
        }
        fake_spark_session = SimpleNamespace(builder=builder)

        with (
            patch.dict(os.environ, environment, clear=True),
            patch("orchestera.spark.session.SparkSession", fake_spark_session),
        ):
            session = OrchesteraSparkSession(
                app_name="smoke",
                executor_instances=1,
                executor_cores=1,
                executor_memory="512m",
            )
            spark = session.__enter__()
            template_path = builder.configurations[
                "spark.kubernetes.executor.podTemplateFile"
            ]
            with open(template_path) as template:
                pod_template = yaml.safe_load(template)
            assert isinstance(pod_template, dict)
            pod_spec = pod_template.get("spec")
            assert isinstance(pod_spec, dict)
            session.__exit__(None, None, None)

        self.assertIs(spark, builder.spark)
        self.assertEqual(builder.configurations["appName"], "smoke")
        self.assertEqual(builder.configurations["spark.submit.deployMode"], "client")
        self.assertEqual(
            builder.configurations["spark.kubernetes.container.image"],
            environment["ORCH_SPARK_K8S_CONTAINER_IMAGE"],
        )
        self.assertEqual(
            builder.configurations[
                "spark.kubernetes.authenticate.driver.serviceAccountName"
            ],
            "workload",
        )
        self.assertEqual(builder.configurations["spark.driver.host"], "10.0.0.4")
        self.assertEqual(builder.configurations["spark.driver.bindAddress"], "10.0.0.4")
        self.assertEqual(
            builder.configurations["spark.kubernetes.executor.limit.cores"], "1"
        )
        self.assertNotIn("spark.eventLog.enabled", builder.configurations)
        self.assertEqual(pod_spec["serviceAccountName"], "workload")
        self.assertEqual(
            pod_spec["nodeSelector"], {"karpenter.sh/nodepool": "tenant-a"}
        )
        self.assertEqual(
            pod_template["metadata"]["annotations"],
            {"karpenter.sh/do-not-disrupt": "true"},
        )
        self.assertFalse(os.path.exists(template_path))

    def test_executor_placement_defaults_follow_each_workspace_namespace(self):
        with patch.dict(os.environ, {}, clear=True):
            for namespace in ("workspace-a", "workspace-b"):
                with self.subTest(namespace=namespace):
                    session = OrchesteraSparkSession(
                        app_name="smoke",
                        executor_instances=2,
                        executor_cores=1,
                        executor_memory="1g",
                    )
                    template_path = session._create_executor_pod_template_file(
                        namespace
                    )
                    try:
                        pod = yaml.safe_load(Path(template_path).read_text())
                        assert isinstance(pod, dict)
                        pod_spec = pod["spec"]
                        self.assertEqual(
                            pod_spec["nodeSelector"],
                            {"karpenter.sh/nodepool": namespace},
                        )
                        self.assertEqual(
                            pod_spec["tolerations"],
                            [
                                {
                                    "key": "orchestera.com/namespace",
                                    "operator": "Equal",
                                    "value": namespace,
                                    "effect": "NoSchedule",
                                }
                            ],
                        )
                    finally:
                        session.__exit__(None, None, None)
                    self.assertFalse(Path(template_path).exists())

    def test_explicit_executor_placement_overrides_workspace_defaults(self):
        with patch.dict(os.environ, {}, clear=True):
            session = OrchesteraSparkSession(
                app_name="smoke",
                executor_instances=2,
                executor_cores=1,
                executor_memory="1g",
                node_selector={"custom": "pool"},
                tolerations=[
                    {
                        "key": "custom-taint",
                        "operator": "Exists",
                        "effect": "NoSchedule",
                    }
                ],
            )
            template_path = session._create_executor_pod_template_file("workspace-a")
            try:
                pod = yaml.safe_load(Path(template_path).read_text())
                assert isinstance(pod, dict)
                pod_spec = pod["spec"]
                self.assertEqual(pod_spec["nodeSelector"], {"custom": "pool"})
                self.assertEqual(pod_spec["tolerations"][0]["key"], "custom-taint")
            finally:
                session.__exit__(None, None, None)

    def test_environment_placement_overrides_workspace_defaults(self):
        environment = {
            "ORCH_SPARK_K8S_NODE_SELECTOR": '{"custom":"pool"}',
            "ORCH_SPARK_K8S_TOLERATIONS": '[{"key":"custom-taint","operator":"Exists"}]',
        }
        with patch.dict(os.environ, environment, clear=True):
            session = OrchesteraSparkSession(
                app_name="smoke",
                executor_instances=2,
                executor_cores=1,
                executor_memory="1g",
            )
            template_path = session._create_executor_pod_template_file("workspace-a")
            try:
                pod = yaml.safe_load(Path(template_path).read_text())
                assert isinstance(pod, dict)
                pod_spec = pod["spec"]
                self.assertEqual(pod_spec["nodeSelector"], {"custom": "pool"})
                self.assertEqual(pod_spec["tolerations"][0]["key"], "custom-taint")
            finally:
                session.__exit__(None, None, None)

    def test_explicit_executor_cpu_limit_override(self):
        session = OrchesteraSparkSession(
            app_name="smoke",
            executor_instances=2,
            executor_cores=1,
            executor_memory="1g",
            additional_spark_conf={"spark.kubernetes.executor.limit.cores": "1.5"},
        )
        conf = session._default_spark_confs()
        conf.update(session.additional_spark_conf)
        self.assertEqual(conf["spark.kubernetes.executor.limit.cores"], "1.5")

    def test_event_log_is_opt_in(self):
        session = OrchesteraSparkSession(
            app_name="smoke",
            executor_instances=1,
            executor_cores=1,
            executor_memory="512m",
            event_log_dir="s3a://logs/spark",
        )
        self.assertEqual(session.event_log_dir, "s3a://logs/spark")
        self.assertNotIn("spark.eventLog.enabled", session._default_spark_confs())


class ExecutorMemoryOverheadTests(unittest.TestCase):
    """The session sets a larger default executor memory overhead."""

    ENVIRONMENT: ClassVar[dict[str, str]] = {
        "KUBERNETES_SERVICE_HOST": "kubernetes.default.svc",
        "KUBERNETES_SERVICE_PORT": "443",
        "ORCH_SPARK_K8S_NAMESPACE": "tenant-a",
        "ORCH_SPARK_K8S_CONTAINER_IMAGE": "ghcr.io/orchestera/docker-images/spark@sha256:"
        + "a" * 64,
        "SPARK_DRIVER_BIND_ADDRESS": "10.0.0.4",
    }

    def _enter(self, **kwargs):
        """Create a session and return its Spark conf and quota request."""
        builder = RecordingBuilder()
        quota_requests = []
        with (
            patch.dict(os.environ, self.ENVIRONMENT, clear=True),
            patch(
                "orchestera.spark.session.SparkSession",
                SimpleNamespace(builder=builder, _instantiatedSession=None),
            ),
            patch(
                "orchestera.spark.session.SparkContext",
                SimpleNamespace(_active_spark_context=None),
            ),
            patch(
                "orchestera.spark.session.warn_if_over_quota",
                lambda namespace, request: quota_requests.append(request),
            ),
        ):
            arguments = {
                "app_name": "smoke",
                "executor_instances": 3,
                "executor_cores": 2,
                "executor_memory": "2g",
            }
            arguments.update(kwargs)
            session = OrchesteraSparkSession(**arguments)
            try:
                session.__enter__()
            finally:
                session.__exit__(None, None, None)
        (request,) = quota_requests
        return builder.configurations, request

    def test_default_overhead_is_768m_or_a_quarter_of_the_heap(self):
        for heap, overhead in (
            ("512m", "768m"),
            ("2g", "768m"),
            ("3g", "768m"),
            ("3073m", "769m"),
            ("4g", "1024m"),
            ("8g", "2048m"),
        ):
            with self.subTest(heap=heap):
                self.assertEqual(default_executor_memory_overhead(heap), overhead)

    def test_no_overhead_settings_apply_the_default(self):
        conf, request = self._enter()
        self.assertEqual(conf["spark.executor.memory"], "2g")
        self.assertEqual(conf["spark.executor.memoryOverhead"], "768m")
        # The quota check counts the pod limit: heap + overhead.
        self.assertEqual(request.memory_mib, Decimal(2048 + 768))
        self.assertEqual(request.total("limits.memory"), Decimal(3 * 2816 * 1024**2))

    def test_default_follows_executor_memory_from_additional_spark_conf(self):
        conf, request = self._enter(
            additional_spark_conf={"spark.executor.memory": "8g"}
        )
        self.assertEqual(conf["spark.executor.memoryOverhead"], "2048m")
        self.assertEqual(request.memory_mib, Decimal(8192 + 2048))

    def test_caller_memory_overhead_is_used_exactly(self):
        conf, request = self._enter(
            executor_memory="1536m",
            additional_spark_conf={"spark.executor.memoryOverhead": "1g"},
        )
        self.assertEqual(conf["spark.executor.memoryOverhead"], "1g")
        self.assertEqual(request.memory_mib, Decimal(1536 + 1024))

    def test_caller_memory_overhead_conf_wins_over_the_argument(self):
        conf, _ = self._enter(
            executor_memory_overhead="1g",
            additional_spark_conf={"spark.executor.memoryOverhead": "512m"},
        )
        self.assertEqual(conf["spark.executor.memoryOverhead"], "512m")

    def test_memory_overhead_argument_replaces_the_default(self):
        conf, request = self._enter(executor_memory_overhead="1200m")
        self.assertEqual(conf["spark.executor.memoryOverhead"], "1200m")
        self.assertEqual(request.memory_mib, Decimal(2048 + 1200))

    def test_caller_overhead_factor_disables_the_default(self):
        for key in (
            "spark.executor.memoryOverheadFactor",
            "spark.kubernetes.memoryOverheadFactor",
        ):
            with self.subTest(key=key):
                conf, request = self._enter(
                    executor_memory="4g", additional_spark_conf={key: "0.5"}
                )
                self.assertNotIn("spark.executor.memoryOverhead", conf)
                self.assertEqual(conf[key], "0.5")
                # Spark uses max(384 MiB, factor x heap).
                self.assertEqual(request.memory_mib, Decimal(4096 + 2048))

    def test_resolve_order(self):
        self.assertEqual(
            resolve_executor_memory_overhead(
                {
                    "spark.executor.memoryOverhead": "2g",
                    "spark.executor.memoryOverheadFactor": "0.5",
                },
                executor_memory="1g",
                executor_memory_overhead="1g",
            ),
            "2g",
        )
        self.assertEqual(
            resolve_executor_memory_overhead(
                {"spark.executor.memoryOverheadFactor": "0.5"},
                executor_memory="1g",
                executor_memory_overhead="1g",
            ),
            "1g",
        )
        self.assertIsNone(
            resolve_executor_memory_overhead(
                {"spark.executor.memoryOverheadFactor": "0.5"},
                executor_memory="1g",
            )
        )
        self.assertEqual(
            resolve_executor_memory_overhead({}, executor_memory="1g"), "768m"
        )


class StaleSparkContextTests(unittest.TestCase):
    """A cell that runs again must not reuse the old SparkContext."""

    ENVIRONMENT: ClassVar[dict[str, str]] = {
        "KUBERNETES_SERVICE_HOST": "kubernetes.default.svc",
        "KUBERNETES_SERVICE_PORT": "443",
        "ORCH_SPARK_K8S_NAMESPACE": "tenant-a",
        "ORCH_SPARK_K8S_CONTAINER_IMAGE": "ghcr.io/orchestera/docker-images/spark@sha256:"
        + "a" * 64,
        "SPARK_DRIVER_BIND_ADDRESS": "10.0.0.4",
    }

    def _enter(self, events, *, active_context=None, existing_session=None):
        builder = RecordingBuilder()
        original_get_or_create = builder.getOrCreate

        def get_or_create():
            events.append("getOrCreate")
            return original_get_or_create()

        builder.getOrCreate = get_or_create
        fake_spark_session = SimpleNamespace(
            builder=builder, _instantiatedSession=existing_session
        )
        with (
            patch.dict(os.environ, self.ENVIRONMENT, clear=True),
            patch("orchestera.spark.session.SparkSession", fake_spark_session),
            patch(
                "orchestera.spark.session.SparkContext",
                SimpleNamespace(_active_spark_context=active_context),
            ),
            patch(
                "orchestera.spark.session.warn_if_over_quota",
                lambda *args: events.append("quota"),
            ),
        ):
            session = OrchesteraSparkSession(
                app_name="new-app",
                executor_instances=1,
                executor_cores=1,
                executor_memory="512m",
            )
            try:
                return session.__enter__()
            finally:
                session.__exit__(None, None, None)

    def test_no_running_context_creates_the_session_directly(self):
        events = []
        self._enter(events)
        self.assertEqual(events, ["quota", "getOrCreate"])

    def test_running_session_is_stopped_before_quota_check_and_create(self):
        events = []
        old_context = SimpleNamespace(
            appName="old-app", stop=lambda: events.append("context.stop")
        )
        old_session = SimpleNamespace(stop=lambda: events.append("session.stop"))
        with self.assertLogs("orchestera.spark.session", "WARNING") as logs:
            self._enter(
                events, active_context=old_context, existing_session=old_session
            )
        # SparkSession.stop() stops the context and clears the cached session.
        self.assertEqual(events, ["session.stop", "quota", "getOrCreate"])
        self.assertIn("'old-app'", logs.output[0])
        self.assertIn("'new-app'", logs.output[0])

    def test_bare_running_context_is_stopped(self):
        events = []
        old_context = SimpleNamespace(
            appName="old-app", stop=lambda: events.append("context.stop")
        )
        with self.assertLogs("orchestera.spark.session", "WARNING"):
            self._enter(events, active_context=old_context)
        self.assertEqual(events, ["context.stop", "quota", "getOrCreate"])

    def test_failed_stop_asks_for_a_kernel_restart_and_creates_nothing(self):
        events = []

        def broken_stop():
            raise ConnectionError("Py4J gateway is gone")

        old_context = SimpleNamespace(appName="old-app", stop=broken_stop)
        with (
            self.assertLogs("orchestera.spark.session", "WARNING"),
            self.assertRaisesRegex(RuntimeError, "Restart the notebook kernel"),
        ):
            self._enter(events, active_context=old_context)
        self.assertEqual(events, [])

    def test_unreadable_app_name_still_stops_the_context(self):
        events = []

        class BrokenContext:
            @property
            def appName(self):
                raise ConnectionError("Py4J gateway is gone")

            def stop(self):
                events.append("context.stop")

        with (
            patch(
                "orchestera.spark.session.SparkContext",
                SimpleNamespace(_active_spark_context=BrokenContext()),
            ),
            patch(
                "orchestera.spark.session.SparkSession",
                SimpleNamespace(_instantiatedSession=None),
            ),
            self.assertLogs("orchestera.spark.session", "WARNING") as logs,
        ):
            stop_active_spark("new-app")
        self.assertEqual(events, ["context.stop"])
        self.assertIn("'unknown'", logs.output[0])


class SessionExitTests(unittest.TestCase):
    def _exit(self, *, own_context, active_context):
        events = []
        session = OrchesteraSparkSession(
            app_name="old-app",
            executor_instances=1,
            executor_cores=1,
            executor_memory="512m",
        )
        session.spark = SimpleNamespace(
            _sc=own_context, stop=lambda: events.append("stop")
        )
        with patch(
            "orchestera.spark.session.SparkContext",
            SimpleNamespace(_active_spark_context=active_context),
        ):
            session.__exit__(None, None, None)
        self.assertIsNone(session.spark)
        return events

    def test_exit_stops_its_own_active_context(self):
        context = object()
        self.assertEqual(
            self._exit(own_context=context, active_context=context), ["stop"]
        )

    def test_exit_leaves_a_newer_session_running(self):
        # A newer session stopped this one and now owns the active context.
        self.assertEqual(self._exit(own_context=object(), active_context=object()), [])

    def test_exit_skips_a_context_that_is_already_stopped(self):
        self.assertEqual(self._exit(own_context=object(), active_context=None), [])


class SparkSessionConnectionsTests(unittest.TestCase):
    """The connections the control plane mounts must reach the session's config."""

    BUCKET_KEY = "spark.hadoop.fs.s3a.bucket.analytics.access.key"
    GLOBAL_PROVIDER = "spark.hadoop.fs.s3a.aws.credentials.provider"
    POD_IDENTITY = "com.amazonaws.auth.EC2ContainerCredentialsProviderWrapper"
    S3_ENTRY: ClassVar[dict] = {
        "name": "analytics",
        "kind": "S3",
        "spark_conf": {BUCKET_KEY: "AKIAEXAMPLE"},
    }

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)

    def build_conf(self, connections, **kwargs):
        """Enter a session against a recording builder; return the conf it applied."""
        path = Path(self._tmp.name) / "connections.json"
        path.write_text(json.dumps(connections), encoding="utf-8")

        builder = RecordingBuilder()
        environment = {
            "KUBERNETES_SERVICE_HOST": "kubernetes.default.svc",
            "KUBERNETES_SERVICE_PORT": "443",
            "ORCH_SPARK_K8S_NAMESPACE": "tenant-a",
            "SPARK_DRIVER_BIND_ADDRESS": "10.0.0.4",
        }
        with (
            patch.dict(os.environ, environment, clear=True),
            patch(
                "orchestera.spark.session.SparkSession",
                SimpleNamespace(builder=builder),
            ),
        ):
            session = OrchesteraSparkSession(
                app_name="smoke",
                executor_instances=1,
                executor_cores=1,
                executor_memory="512m",
                executor_image="ghcr.io/orchestera/docker-images/spark@sha256:"
                + "a" * 64,
                connections_file=str(path),
                **kwargs,
            )
            session.__enter__()
            session.__exit__(None, None, None)
        return builder.configurations

    def test_a_mounted_connection_reaches_the_spark_conf(self):
        conf = self.build_conf([self.S3_ENTRY])
        self.assertEqual(conf[self.BUCKET_KEY], "AKIAEXAMPLE")

    def test_per_bucket_keys_leave_the_pod_identity_provider_in_place(self):
        conf = self.build_conf([self.S3_ENTRY])

        self.assertEqual(conf[self.BUCKET_KEY], "AKIAEXAMPLE")
        self.assertEqual(conf[self.GLOBAL_PROVIDER], self.POD_IDENTITY)

    def test_an_explicit_caller_override_still_wins(self):
        conf = self.build_conf(
            [self.S3_ENTRY],
            additional_spark_conf={self.BUCKET_KEY: "AKIAOVERRIDE"},
        )
        self.assertEqual(conf[self.BUCKET_KEY], "AKIAOVERRIDE")

    def test_s3a_keys_are_redacted_and_a_caller_cannot_loosen_it(self):
        conf = self.build_conf(
            [self.S3_ENTRY],
            additional_spark_conf={"spark.redaction.regex": "(?i)password"},
        )
        pattern = re.compile(conf["spark.redaction.regex"])
        for key in (
            self.BUCKET_KEY,
            "spark.hadoop.fs.s3a.bucket.analytics.secret.key",
            "spark.hadoop.fs.s3a.bucket.analytics.session.token",
            "spark.hadoop.fs.s3a.access.key",
        ):
            with self.subTest(key=key):
                self.assertIsNotNone(pattern.search(key))

    def test_executors_stay_do_not_disrupt_and_a_caller_cannot_drop_it(self):
        key = "spark.kubernetes.executor.annotation.karpenter.sh/do-not-disrupt"
        self.assertEqual(self.build_conf([])[key], "true")
        conf = self.build_conf([], additional_spark_conf={key: "false"})
        self.assertEqual(conf[key], "true")

    def test_no_connections_leaves_the_defaults_untouched(self):
        conf = self.build_conf([])

        self.assertNotIn(self.BUCKET_KEY, conf)
        self.assertEqual(conf[self.GLOBAL_PROVIDER], self.POD_IDENTITY)


if __name__ == "__main__":
    unittest.main()
