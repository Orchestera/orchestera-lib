"""Create client-mode Spark sessions from an Orchestera notebook pod."""

# The package dependencies are installed in the project uv environment. Some
# editor hosts do not expose that environment to Pyright.
# pyright: reportMissingImports=false

import json
import logging
import math
import os
import socket
import tempfile
from collections.abc import Mapping, Sequence
from decimal import Decimal
from pathlib import Path
from typing import Any

import yaml
from pyspark import SparkContext
from pyspark.sql import SparkSession

from orchestera.connections import spark_conf_from_file
from orchestera.kubernetes.pod_spec_builder import (
    DO_NOT_DISRUPT_ANNOTATION,
    build_executor_pod_spec,
)
from orchestera.spark.quota_check import (
    executor_request,
    parse_spark_memory_mib,
    warn_if_over_quota,
)

logger = logging.getLogger(__name__)

# Spark 3.5's own default, pinned: the Spark UI and event logs (and so the
# History Server) show matching conf values as *********(redacted). Workspace
# connections put S3 keys in `spark.hadoop.fs.s3a.bucket.<b>.access.key` /
# `.secret.key` / `.session.token`; applied last so no caller conf can loosen it.
REDACTION_REGEX = "(?i)secret|password|token|access[.]?key"

# Spark applies annotation confs over the pod template's, so this is pinned
# after caller conf too: a caller can't let Karpenter evict executors mid-job.
EXECUTOR_DO_NOT_DISRUPT_CONF = (
    f"spark.kubernetes.executor.annotation.{DO_NOT_DISRUPT_ANNOTATION}"
)


# Default executor memory overhead: max(768 MiB, 25% of executor memory).
# Spark's own default, max(384 MiB, 10%), is too small for PySpark executors.
# The pod limit is heap + overhead, and the kernel stops (OOMKilled, exit 137)
# a pod whose off-heap memory goes over it: JVM non-heap (metaspace, code
# cache, thread stacks), Netty shuffle buffers, and one Python worker for each
# executor core. 768 MiB is the smallest overhead that worked in production
# tests with 1-2 cores. 25% keeps the share of the pod for off-heap memory
# near the same for larger executors.
DEFAULT_EXECUTOR_MEMORY_OVERHEAD_MIN_MIB = 768
DEFAULT_EXECUTOR_MEMORY_OVERHEAD_FACTOR = Decimal("0.25")

# If the caller sets one of these, Spark computes the overhead from the
# factor, so the session does not set an explicit overhead.
# `spark.kubernetes.memoryOverheadFactor` is the older name that Spark 3.5
# still reads on Kubernetes.
_MEMORY_OVERHEAD_FACTOR_CONFS = (
    "spark.executor.memoryOverheadFactor",
    "spark.kubernetes.memoryOverheadFactor",
)


def default_executor_memory_overhead(executor_memory: str) -> str:
    """Return the default `spark.executor.memoryOverhead` for an executor heap.

    The value is max(768 MiB, 25% of `executor_memory`), in whole MiB (for
    example "768m" for "2g", "1024m" for "4g").
    """
    heap_mib = parse_spark_memory_mib(executor_memory)
    overhead_mib = max(
        DEFAULT_EXECUTOR_MEMORY_OVERHEAD_MIN_MIB,
        math.ceil(heap_mib * DEFAULT_EXECUTOR_MEMORY_OVERHEAD_FACTOR),
    )
    return f"{overhead_mib}m"


def resolve_executor_memory_overhead(
    spark_conf: Mapping[str, str],
    *,
    executor_memory: str,
    executor_memory_overhead: str | None = None,
) -> str | None:
    """Return the `spark.executor.memoryOverhead` value the session sets.

    `spark_conf` holds the caller's Spark settings. The order, highest first:

    1. `spark.executor.memoryOverhead` in `spark_conf`: the caller value.
    2. The `executor_memory_overhead` argument.
    3. A memory overhead factor in `spark_conf`: None. Spark uses the factor.
    4. Otherwise: `default_executor_memory_overhead()` of the executor memory
       (`spark.executor.memory` in `spark_conf`, else `executor_memory`).
    """
    if "spark.executor.memoryOverhead" in spark_conf:
        return str(spark_conf["spark.executor.memoryOverhead"])
    if executor_memory_overhead is not None:
        return executor_memory_overhead
    if any(key in spark_conf for key in _MEMORY_OVERHEAD_FACTOR_CONFS):
        return None
    return default_executor_memory_overhead(
        str(spark_conf.get("spark.executor.memory", executor_memory))
    )


def get_kubernetes_host_addr() -> str:
    """Return the in-cluster Kubernetes API endpoint."""
    host = os.environ.get("KUBERNETES_SERVICE_HOST")
    port = os.environ.get("KUBERNETES_SERVICE_PORT")
    if not host or not port:
        raise ValueError(
            "KUBERNETES_SERVICE_HOST and KUBERNETES_SERVICE_PORT must be set"
        )
    return f"https://{host}:{port}"


def _json_object_from_env(name: str) -> dict[str, str] | None:
    value = os.environ.get(name)
    if not value:
        return None
    try:
        decoded = json.loads(value)
    except json.JSONDecodeError as exc:
        raise ValueError(f"{name} must be a JSON object") from exc
    if not isinstance(decoded, dict) or not all(
        isinstance(key, str) and isinstance(item, str) for key, item in decoded.items()
    ):
        raise ValueError(f"{name} must be a JSON object with string keys and values")
    return decoded


def _json_list_from_env(name: str) -> list[dict[str, Any]] | None:
    value = os.environ.get(name)
    if not value:
        return None
    try:
        decoded = json.loads(value)
    except json.JSONDecodeError as exc:
        raise ValueError(f"{name} must be a JSON list") from exc
    if not isinstance(decoded, list) or not all(
        isinstance(item, dict) for item in decoded
    ):
        raise ValueError(f"{name} must be a JSON list of objects")
    return decoded


def stop_active_spark(new_app_name: str) -> None:
    """Stop a SparkContext that an earlier session left running in this process.

    A process has one SparkContext. If one is running, `getOrCreate()` returns
    it with its old executor settings and only tries to apply the new SQL
    settings (`applyModifiableSettings`), which can hang and break Py4J. This
    happens when a marimo or Jupyter cell that creates a session runs again
    before the old session stops. Stop the old context first, so that the new
    session gets the settings it asks for.
    """
    active_context = SparkContext._active_spark_context
    if active_context is None:
        return
    try:
        old_app_name = active_context.appName
    except Exception:  # noqa: BLE001 -- the name is only for the log line
        old_app_name = "unknown"
    logger.warning(
        "Stopping the running Spark session %r before creating %r. A notebook "
        "runs one Spark session at a time, and the old one keeps its executor "
        "settings.",
        old_app_name,
        new_app_name,
    )
    # SparkSession.stop() also clears the cached session that getOrCreate()
    # would otherwise return. A bare SparkContext has no session to clear.
    existing_session = getattr(SparkSession, "_instantiatedSession", None)
    try:
        if existing_session is not None:
            existing_session.stop()
        else:
            active_context.stop()
    except Exception as exc:
        raise RuntimeError(
            f"Could not stop the running Spark session {old_app_name!r}: {exc}. "
            "Restart the notebook kernel, then create the session again."
        ) from exc


class OrchesteraSparkSession:
    """A client-mode Spark session whose executor settings come from the notebook pod."""

    def __init__(
        self,
        *,
        app_name: str,
        executor_instances: int,
        executor_cores: int,
        executor_memory: str,
        executor_memory_overhead: str | None = None,
        spark_jars_packages: str | None = None,
        additional_spark_conf: Mapping[str, str] | None = None,
        executor_image: str | None = None,
        service_account_name: str | None = None,
        event_log_dir: str | None = None,
        node_selector: Mapping[str, str] | None = None,
        tolerations: Sequence[Mapping[str, Any]] | None = None,
        python_executable: str | None = None,
        connections_file: str | None = None,
    ) -> None:
        self.app_name = app_name
        self.executor_instances = executor_instances
        self.executor_cores = executor_cores
        self.executor_memory = executor_memory
        self.executor_memory_overhead = executor_memory_overhead
        self.spark_jars_packages = spark_jars_packages
        self.additional_spark_conf = dict(additional_spark_conf or {})
        self.executor_image = executor_image or os.environ.get(
            "ORCH_SPARK_K8S_CONTAINER_IMAGE"
        )
        self.service_account_name = service_account_name or os.environ.get(
            "ORCH_SPARK_K8S_SERVICE_ACCOUNT", "workload"
        )
        self.event_log_dir = (
            event_log_dir
            if event_log_dir is not None
            else os.environ.get("ORCH_SPARK_EVENT_LOG_DIR")
        )
        self.node_selector = (
            dict(node_selector)
            if node_selector is not None
            else _json_object_from_env("ORCH_SPARK_K8S_NODE_SELECTOR")
        )
        self.tolerations = (
            list(tolerations)
            if tolerations is not None
            else _json_list_from_env("ORCH_SPARK_K8S_TOLERATIONS")
        )
        self.python_executable = python_executable or os.environ.get(
            "PYSPARK_PYTHON", "/opt/venv/bin/python"
        )
        self.connections_file = connections_file
        self.spark: SparkSession | None = None
        self._executor_pod_template_file: str | None = None

    def __enter__(self) -> SparkSession:
        if not self.executor_image:
            raise ValueError(
                "ORCH_SPARK_K8S_CONTAINER_IMAGE must be set to an immutable image digest"
            )

        driver_namespace = os.environ.get("ORCH_SPARK_K8S_NAMESPACE")
        if not driver_namespace:
            raise ValueError(
                "ORCH_SPARK_K8S_NAMESPACE environment variable must be set"
            )

        driver_host = os.environ.get(
            "SPARK_DRIVER_BIND_ADDRESS"
        ) or socket.gethostbyname(socket.gethostname())
        logger.info(
            "Creating client-mode Spark session in namespace %s", driver_namespace
        )

        builder: Any = SparkSession.builder
        builder = (
            builder.appName(self.app_name)
            .master(f"k8s://{get_kubernetes_host_addr()}")
            .config("spark.submit.deployMode", "client")
            .config("spark.kubernetes.container.image", self.executor_image)
            .config("spark.kubernetes.namespace", driver_namespace)
            .config(
                "spark.kubernetes.authenticate.driver.serviceAccountName",
                self.service_account_name,
            )
            .config("spark.driver.host", driver_host)
            .config("spark.driver.bindAddress", driver_host)
            .config("spark.executor.instances", self.executor_instances)
            .config("spark.executor.memory", self.executor_memory)
            .config("spark.executor.cores", self.executor_cores)
            .config(
                "spark.kubernetes.executor.podTemplateFile",
                self._create_executor_pod_template_file(driver_namespace),
            )
        )

        spark_conf = self._default_spark_confs()
        # The workspace's own S3 credentials, mounted by the control plane.
        # After the defaults so per-bucket keys win over the global Pod
        # Identity provider, before additional_spark_conf so an explicit
        # caller override still wins over both.
        spark_conf.update(spark_conf_from_file(self.connections_file))
        if self.event_log_dir:
            spark_conf.update(
                {
                    "spark.eventLog.enabled": "true",
                    "spark.eventLog.dir": self.event_log_dir,
                }
            )
        spark_conf.update(self.additional_spark_conf)
        # After caller conf, so the quota check below includes the overhead.
        # The pod memory limit is heap + overhead.
        memory_overhead = resolve_executor_memory_overhead(
            self.additional_spark_conf,
            executor_memory=self.executor_memory,
            executor_memory_overhead=self.executor_memory_overhead,
        )
        if memory_overhead is not None:
            spark_conf["spark.executor.memoryOverhead"] = memory_overhead
        spark_conf["spark.redaction.regex"] = REDACTION_REGEX
        spark_conf[EXECUTOR_DO_NOT_DISRUPT_CONF] = "true"
        for key, value in spark_conf.items():
            builder = builder.config(key, value)
        if self.spark_jars_packages:
            builder = builder.config("spark.jars.packages", self.spark_jars_packages)

        # After all settings are valid, so a bad argument does not stop a
        # working session. Before the quota check, so the old session's
        # executors do not count as used quota.
        stop_active_spark(self.app_name)

        # Before getOrCreate: once Spark starts, a quota rejection only shows
        # up as a repeated 403 in the executor allocator log.
        warn_if_over_quota(
            driver_namespace,
            executor_request(
                executor_instances=self.executor_instances,
                executor_cores=self.executor_cores,
                executor_memory=self.executor_memory,
                spark_conf=spark_conf,
            ),
        )

        spark = builder.getOrCreate()
        self.spark = spark
        return spark

    def __exit__(self, exc_type: object, exc_value: object, traceback: object) -> None:
        if self.spark:
            # A later session may already have stopped this context (see
            # stop_active_spark). Stopping it again would clear PySpark's
            # pointer to the newer, still running context, and the next
            # getOrCreate() would fail.
            own_context = getattr(self.spark, "_sc", None)
            if own_context is None or own_context is SparkContext._active_spark_context:
                self.spark.stop()
            self.spark = None
        if self._executor_pod_template_file:
            Path(self._executor_pod_template_file).unlink(missing_ok=True)
            self._executor_pod_template_file = None

    def _create_executor_pod_template_file(self, namespace: str) -> str:
        secrets = os.environ.get("ORCH_SPARK_K8S_ENVS_LIST")
        pod_spec = build_executor_pod_spec(
            application_name=self.app_name,
            in_cluster=True,
            namespace=namespace,
            secrets=secrets.split(",") if secrets else None,
            service_account_name=self.service_account_name,
            node_selector=(
                self.node_selector
                if self.node_selector is not None
                else {"karpenter.sh/nodepool": namespace}
            ),
            tolerations=(
                self.tolerations
                if self.tolerations is not None
                else [
                    {
                        "key": "orchestera.com/namespace",
                        "operator": "Equal",
                        "value": namespace,
                        "effect": "NoSchedule",
                    }
                ]
            ),
            python_executable=self.python_executable,
        )
        with tempfile.NamedTemporaryFile(
            delete=False, suffix=".yaml", mode="w"
        ) as tmpfile:
            yaml.safe_dump(pod_spec, tmpfile, default_flow_style=False)
            self._executor_pod_template_file = tmpfile.name
        return self._executor_pod_template_file

    def _default_spark_confs(self) -> dict[str, str]:
        return {
            "spark.default.parallelism": "4",
            # Tenant ResourceQuota requires an executor CPU limit as well as a request.
            "spark.kubernetes.executor.limit.cores": str(self.executor_cores),
            "spark.executor.extraClassPath": "/opt/spark/jars/hadoop-aws-3.3.4.jar:/opt/spark/jars/aws-java-sdk-bundle-1.12.746.jar",
            "spark.driver.extraJavaOptions": "-Dcom.amazonaws.sdk.ecsFullUriAllowedHosts=169.254.170.23,localhost,127.0.0.1",
            "spark.executor.extraJavaOptions": "-Dcom.amazonaws.sdk.ecsFullUriAllowedHosts=169.254.170.23,localhost,127.0.0.1",
            "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
            "spark.hadoop.fs.s3a.aws.credentials.provider": "com.amazonaws.auth.EC2ContainerCredentialsProviderWrapper",
            "spark.executorEnv.AWS_EC2_METADATA_DISABLED": "true",
            "spark.kubernetes.driverEnv.AWS_EC2_METADATA_DISABLED": "true",
            "spark.executorEnv.HOME": "/workspace",
            "spark.executorEnv.PYSPARK_PYTHON": self.python_executable,
        }
