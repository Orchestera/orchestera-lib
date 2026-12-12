"""Warn before a Spark session asks for more than the namespace quota has free.

Executor pods that exceed the namespace ResourceQuota are rejected by the
Kubernetes API. Spark then logs the same 403 again and again, and the job
waits with no executors. This module compares the executor request with the
free quota before the session starts and logs one clear warning.

The check never raises. When the quota can't be read (no in-cluster config,
no RBAC permission, API error), it logs at DEBUG and the session starts as
before.
"""

# pyright: reportMissingImports=false

import logging
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from decimal import Decimal

logger = logging.getLogger(__name__)

_MIB = Decimal(1024**2)
# Spark's defaults for executor memory overhead on Kubernetes (Spark 3.5):
# max(384 MiB, 10% of executor memory).
_MIN_OVERHEAD_MIB = Decimal(384)
_DEFAULT_OVERHEAD_FACTOR = Decimal("0.1")

_SPARK_SIZE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*([kmgtp]?)b?\s*$", re.IGNORECASE)
_SPARK_SIZE_MIB = {
    "": Decimal(1),  # Spark reads a bare number as MiB for executor memory
    "k": Decimal(1) / 1024,
    "m": Decimal(1),
    "g": Decimal(1024),
    "t": Decimal(1024**2),
    "p": Decimal(1024**3),
}


@dataclass(frozen=True)
class ExecutorRequest:
    """What all executors of one session ask Kubernetes for, in total."""

    instances: int
    cpu_request: Decimal
    cpu_limit: Decimal
    memory_mib: Decimal  # request == limit for Spark executor pods

    def total(self, resource: str) -> Decimal | None:
        """The total for a quota resource name, or None if not covered."""
        per_pod = {
            "cpu": self.cpu_request,
            "requests.cpu": self.cpu_request,
            "limits.cpu": self.cpu_limit,
            "memory": self.memory_mib * _MIB,
            "requests.memory": self.memory_mib * _MIB,
            "limits.memory": self.memory_mib * _MIB,
            "pods": Decimal(1),
        }.get(resource)
        return None if per_pod is None else per_pod * self.instances


def parse_spark_memory_mib(value: str) -> Decimal:
    """Parse a Spark memory size ("1500m", "3g", "2048") into MiB."""
    match = _SPARK_SIZE.match(str(value))
    if not match:
        raise ValueError(f"unrecognised Spark memory size {value!r}")
    return Decimal(match.group(1)) * _SPARK_SIZE_MIB[match.group(2).lower()]


def executor_request(
    *,
    executor_instances: int,
    executor_cores: int,
    executor_memory: str,
    spark_conf: Mapping[str, str],
) -> ExecutorRequest:
    """Work out the executor pod size the same way Spark does on Kubernetes."""
    instances = int(spark_conf.get("spark.executor.instances", executor_instances))
    cores = Decimal(str(spark_conf.get("spark.executor.cores", executor_cores)))
    cpu_request = Decimal(
        str(spark_conf.get("spark.kubernetes.executor.request.cores", cores))
    )
    cpu_limit = Decimal(
        str(spark_conf.get("spark.kubernetes.executor.limit.cores", cpu_request))
    )

    heap_mib = parse_spark_memory_mib(
        spark_conf.get("spark.executor.memory", executor_memory)
    )
    if "spark.executor.memoryOverhead" in spark_conf:
        overhead_mib = parse_spark_memory_mib(
            spark_conf["spark.executor.memoryOverhead"]
        )
    else:
        # Spark 3.5 on Kubernetes reads the older
        # spark.kubernetes.memoryOverheadFactor when the executor factor is
        # not set.
        factor = Decimal(
            str(
                spark_conf.get(
                    "spark.executor.memoryOverheadFactor",
                    spark_conf.get(
                        "spark.kubernetes.memoryOverheadFactor",
                        _DEFAULT_OVERHEAD_FACTOR,
                    ),
                )
            )
        )
        overhead_mib = max(_MIN_OVERHEAD_MIB, (heap_mib * factor).to_integral_value())
    pyspark_mib = (
        parse_spark_memory_mib(spark_conf["spark.executor.pyspark.memory"])
        if "spark.executor.pyspark.memory" in spark_conf
        else Decimal(0)
    )
    return ExecutorRequest(
        instances=instances,
        cpu_request=cpu_request,
        cpu_limit=cpu_limit,
        memory_mib=heap_mib + overhead_mib + pyspark_mib,
    )


@dataclass(frozen=True)
class QuotaShortfall:
    quota_name: str
    resource: str
    requested: Decimal
    free: Decimal
    hard: Decimal
    used: Decimal


def find_shortfalls(
    request: ExecutorRequest, quotas: Iterable[object]
) -> list[QuotaShortfall]:
    """Compare the request with each quota's `hard - used`.

    `quotas` are `V1ResourceQuota` objects (or anything with the same
    `metadata.name`, `status.hard` and `status.used` shape).
    """
    from kubernetes.utils import parse_quantity

    shortfalls = []
    for quota in quotas:
        status = getattr(quota, "status", None)
        hard = (getattr(status, "hard", None) or {}) if status else {}
        used = (getattr(status, "used", None) or {}) if status else {}
        for resource, hard_value in hard.items():
            requested = request.total(resource)
            if requested is None:
                continue
            hard_amount = parse_quantity(hard_value)
            used_amount = parse_quantity(used.get(resource, "0"))
            free = hard_amount - used_amount
            if requested > free:
                shortfalls.append(
                    QuotaShortfall(
                        quota_name=quota.metadata.name,
                        resource=resource,
                        requested=requested,
                        free=free,
                        hard=hard_amount,
                        used=used_amount,
                    )
                )
    return shortfalls


def _fmt(resource: str, amount: Decimal) -> str:
    if resource.endswith("memory"):
        return f"{(amount / _MIB).quantize(Decimal(1))}Mi"
    return f"{amount.normalize():f}"


def _per_executor(request: ExecutorRequest, resource: str) -> Decimal:
    total = request.total(resource) or Decimal(0)
    return total / request.instances if request.instances else Decimal(0)


def format_warning(request: ExecutorRequest, shortfalls: list[QuotaShortfall]) -> str:
    lines = [
        f"This Spark session asks for more than the workspace quota has free. "
        f"Some of the {request.instances} executors will not start, and the job "
        f"can wait with no executors.",
    ]
    for s in shortfalls:
        per_executor = _per_executor(request, s.resource)
        fits = int(s.free // per_executor) if per_executor > 0 else 0
        lines.append(
            f"  {s.resource}: executors need {_fmt(s.resource, s.requested)} "
            f"({request.instances} x {_fmt(s.resource, per_executor)}), "
            f"free {_fmt(s.resource, s.free)} "
            f"(quota {_fmt(s.resource, s.hard)}, other pods use "
            f"{_fmt(s.resource, s.used)}). Room for {max(fits, 0)} executor(s) "
            f"of this size."
        )
    lines.append(
        "  Use fewer or smaller executors (executor_instances, executor_cores, "
        "executor_memory), or increase the workspace node limit."
    )
    return "\n".join(lines)


def warn_if_over_quota(namespace: str, request: ExecutorRequest) -> str | None:
    """Log a warning if the executors don't fit the free quota.

    Returns the warning text, or None when it fits or the check can't run.
    """
    try:
        from kubernetes import client, config

        config.load_incluster_config()
        quotas = (
            client.CoreV1Api()
            .list_namespaced_resource_quota(namespace, _request_timeout=5)
            .items
        )
        shortfalls = find_shortfalls(request, quotas)
    except Exception as exc:  # noqa: BLE001 -- best effort, never block a session
        logger.debug("Skipped the executor quota check: %s", exc)
        return None
    if not shortfalls:
        return None
    message = format_warning(request, shortfalls)
    logger.warning(message)
    return message
