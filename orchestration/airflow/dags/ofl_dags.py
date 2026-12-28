"""Airflow 3 DAGs for the Open-Finance LakeHouse — generated from the registry.

Topology (data-aware, isolated per series, shared layers). The shape is derived
from ``sources/registry.yml`` at parse time, so the counts below are whatever the
registry currently yields — today 12 handlers / 55 registered series:

    ofl_ingest_<source>  (x12, one per HANDLER with >=1 active series)
        ├─ one static task per series  --emit--> Asset(bronze/<series>)   (55 assets)
        └─ ingest_done (runs when every series task has ended, pass or fail)
                                       --emit--> Asset(ingest/<source>)   (12 assets)
                                                      |
    ofl_silver  (schedule = ALL ingest/<source> assets)
                                       --emit--> Asset(silver/fact_observation)
                                                      |
    ofl_gold    (schedule = silver asset)      --emit--> Asset(gold/marts)

Plus `ofl_backfill`: a manual full-rebuild button (ingest-all -> silver -> gold),
and `ofl_expected_series`: once a day, the list of active series for the alert service.

Granularity (committee decision, see ofl-pipeline-observability memory):
  * DAGs are per-SOURCE/handler — the unit that actually fails together (API
    outage, expired token, rate-limit), not per-domain (which masks the series).
  * Each series is its OWN static task with its OWN bronze Asset and its OWN
    on_failure_callback, so a failing series never blocks/masks its siblings and
    raises one individually-attributable alert. (Static tasks, not dynamic
    mapping: a KubernetesPodOperator can't emit per-map-index Asset events.)
    B3's two sites are the exception, the portal (b3_arquivos) and the yearly files
    (b3_cotahist): the tasks of each run in registry order, without retries, and
    stop at the first failure, so that a site is not asked again after refusing us.
    A pod that the namespace's quota refused never asked the site: it gets one more
    try, ten minutes later (``_quota_wait.py``).
  * silver/gold stay shared singletons, scheduled by Asset events with
    max_active_runs=1 + idempotent MERGE, so partial/bursty bronze is safe.
  * silver runs ONCE per ingest wave: it waits for every source DAG to finish
    (``ingest_done`` fires on ``all_done``, so a failing series still does not
    hold silver back). Until 2026-10 it ran on ANY bronze asset, which on a small
    node meant 3-4 full Spark MERGEs per night competing with the ingests for CPU.
    ``OFL_SILVER_TRIGGER=any`` restores that. After re-running a single source by
    hand, trigger ``ofl_silver`` by hand too.

Node memory is governed by Airflow POOLS, not granularity: all ingest pods share
``ofl_ingest`` (2 slots) and Spark runs alone in ``ofl_spark`` (1 slot). These
pools must exist in Airflow (created via Helm values / `airflow pools set`).
"""

from __future__ import annotations

import os
from itertools import pairwise

import pendulum
from airflow import DAG
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from kubernetes.client import models as k8s

try:  # Airflow 3 conditional asset expressions
    from airflow.sdk import Asset, AssetAny
except ImportError:  # pragma: no cover - fallback for shims without AssetAny
    from airflow.sdk import Asset

    AssetAny = None

from ofl.registry import load_registry

from _alerts import ofl_clear_failure_alert, ofl_failure_alert
from _quota_wait import QuotaWaitPodOperator

# --- cluster wiring (override via Airflow env) --------------------------------
# Two lane-specific images (see docker/): the slim image runs Polars ingest +
# DuckDB gold (no JVM); the spark image runs the silver conform/MERGE.
_REPO = os.getenv("OFL_IMAGE_REPO", "ghcr.io/rmonteiro-pereira/open-finance-lakehouse")
SLIM_IMAGE = os.getenv("OFL_SLIM_IMAGE", f"{_REPO}:slim")
SPARK_IMAGE = os.getenv("OFL_SPARK_IMAGE", f"{_REPO}:spark")
NAMESPACE = os.getenv("OFL_NAMESPACE", "default")
MINIO_SECRET = os.getenv("OFL_MINIO_SECRET", "minio-creds")
# On a cluster whose shared object store hands out S3_* keys (midgard's platform Secret
# `ofl-s3-creds`), name that Secret here. Pods then map its keys onto the MINIO_* names the
# code reads and mount the path-style client config. Left empty, MINIO_SECRET is used as is.
S3_SECRET = os.getenv("OFL_S3_SECRET", "")
S3_CLIENT_CONFIG = os.getenv("OFL_S3_CLIENT_CONFIG", "s3-client-config")
PULL_SECRET = os.getenv("OFL_PULL_SECRET", "ghcr-pull")
ANBIMA_SECRET = os.getenv("OFL_ANBIMA_SECRET", "anbima-creds")

# Concurrency pools — the load-bearing memory guardrail on the single node.
INGEST_POOL = os.getenv("OFL_INGEST_POOL", "ofl_ingest")  # slots=2
SPARK_POOL = os.getenv("OFL_SPARK_POOL", "ofl_spark")  # slots=1, Spark never co-runs with ingest

# "cycle": silver runs once, after every source DAG has finished. "any": silver runs
# on any bronze refresh (the pre-2026-10 behaviour).
SILVER_TRIGGER = os.getenv("OFL_SILVER_TRIGGER", "cycle")

# Bucket for the public snapshot, on the lakehouse's own store unless the Secret named by
# OFL_PUBLISH_SECRET points OFL_PUBLISH_* elsewhere. With neither set the deployment
# publishes nothing and `ofl_gold` has no publish task.
PUBLISH_BUCKET = os.getenv("OFL_PUBLISH_BUCKET", "")
PUBLISH_FIRST_RUN = os.getenv("OFL_PUBLISH_FIRST_RUN", "")
PUBLISH_SECRET = os.getenv("OFL_PUBLISH_SECRET", "")

# Pushgateway for per-series metrics — surfaced to pods so the ingest CLI and the
# failure callback push to the same gateway.
PUSHGATEWAY_URL = os.getenv("OFL_PUSHGATEWAY_URL", "")


def _platform_s3_env(secret_name: str) -> list:
    """MINIO_* and bucket settings read from the platform's S3_* keys."""
    key_for_variable = {
        "MINIO_ENDPOINT": "S3_ENDPOINT",
        "MINIO_USER": "S3_ACCESS_KEY_ID",
        "MINIO_PASSWORD": "S3_SECRET_ACCESS_KEY",
        "LAKEHOUSE_BUCKET": "LAKEHOUSE_BUCKET",
        "AWS_REGION": "AWS_REGION",
    }
    env = [
        k8s.V1EnvVar(
            name=variable,
            value_from=k8s.V1EnvVarSource(secret_key_ref=k8s.V1SecretKeySelector(name=secret_name, key=key)),
        )
        for variable, key in key_for_variable.items()
    ]
    env.append(k8s.V1EnvVar(name="AWS_CONFIG_FILE", value="/etc/ofl/s3/config"))
    return env


_S3_ENV = _platform_s3_env(S3_SECRET) if S3_SECRET else []
_S3_VOLUMES = [k8s.V1Volume(name="s3-client-config", config_map=k8s.V1ConfigMapVolumeSource(name=S3_CLIENT_CONFIG))] if S3_SECRET else []
_S3_MOUNTS = [k8s.V1VolumeMount(name="s3-client-config", mount_path="/etc/ofl/s3", read_only=True)] if S3_SECRET else []

# The images run as user 10001 (docker/Dockerfile*), and the namespace may enforce the
# "restricted" Pod Security level, which refuses pods that do not say all of this.
_POD_SECURITY = k8s.V1PodSecurityContext(
    run_as_non_root=True,
    run_as_user=10001,
    run_as_group=10001,
    fs_group=10001,
    seccomp_profile=k8s.V1SeccompProfile(type="RuntimeDefault"),
)
_CONTAINER_SECURITY = k8s.V1SecurityContext(
    allow_privilege_escalation=False,
    capabilities=k8s.V1Capabilities(drop=["ALL"]),
    run_as_non_root=True,
    seccomp_profile=k8s.V1SeccompProfile(type="RuntimeDefault"),
)

# The spark image reads the platform's own S3_* names, the slim image reads MINIO_*; with a platform
# Secret, pods get both: the Secret as is, plus the MINIO_* names mapped above.
_ENV_FROM = [k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name=S3_SECRET if S3_SECRET else MINIO_SECRET))]
_ENV_FROM += [
    # ANBIMA Feed creds (ANBIMA_CLIENT_ID/SECRET) — optional so pods (and clusters
    # without the secret) still start; only the anbima ingest task needs them.
    k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name=ANBIMA_SECRET, optional=True)),
]
_PULL = [k8s.V1LocalObjectReference(name=PULL_SECRET)]
_POD_ENV = _S3_ENV + ([k8s.V1EnvVar(name="OFL_PUSHGATEWAY_URL", value=PUSHGATEWAY_URL)] if PUSHGATEWAY_URL else [])

# Per-task pod sizing. Request is tiny (256Mi) because the node sits ~95-99% on
# memory *requests* but only ~66% real RAM; the 3Gi limit lets Spark burst into
# the free RAM while staying schedulable. (Same fix applied to the retired Kedro DAG.)
# The limit was 3Gi until 2026-10: b3_cotahist peaks at ~3.9 GiB of anonymous memory
# (two full annual archives in one frame), so the kernel OOM-killed it on every try.
# 5Gi covers it; the other 50 series stay around 150 MiB, so this only moves the cap.
_RESOURCES = k8s.V1ResourceRequirements(
    requests={"cpu": "250m", "memory": "256Mi"},
    limits={"cpu": "1500m", "memory": os.getenv("OFL_INGEST_MEMORY_LIMIT", "5Gi")},
)
# The silver lane runs a Spark JVM that MERGEs each fact's full bronze every run;
# the largest (fact_derivatives_quote) needs a ~4g driver heap (see
# OFL_SPARK_DRIVER_MEMORY), so its pod gets a bigger limit to host that heap +
# overhead. Request stays tiny (node is oversubscribed on requests, not real RAM).
_SPARK_RESOURCES = k8s.V1ResourceRequirements(
    requests={"cpu": "250m", "memory": "256Mi"},
    limits={"cpu": "2000m", "memory": "6Gi"},
)
# The list of expected series is read from the registry and sent, which takes about 40 MiB.
# It runs outside the pool of the collections, so it may meet them after a delay or a run by hand. The
# namespace's quota counts limits, and four collections nearly fill it, so this limit has to stay small.
_EXPECTED_SERIES_RESOURCES = k8s.V1ResourceRequirements(
    requests={"cpu": "50m", "memory": "64Mi"},
    limits={"cpu": "100m", "memory": "256Mi"},
)

# No task may run forever: a series stuck on a dead endpoint once held its source DAG (and so
# silver) for 47 minutes with nothing to stop it. Ingest and gold get one limit, Spark another.
_TASK_TIMEOUT = pendulum.duration(minutes=int(os.getenv("OFL_TASK_TIMEOUT_MIN", "45")))
_SPARK_TIMEOUT = pendulum.duration(minutes=int(os.getenv("OFL_SPARK_TIMEOUT_MIN", "120")))
_DEFAULTS = {
    "retries": 2,
    "retry_delay": pendulum.duration(minutes=2),
    "execution_timeout": _TASK_TIMEOUT,
}


# Sources that must not be asked again on the day they refuse us. Their tasks run one after the other, so a failure
# holds back the rest, and Airflow does not retry them: their collectors already try passing errors again.
# A pod that the quota refused never asked the source, so QuotaWaitPodOperator tries that one once more.
_STOP_AT_THE_FIRST_FAILURE = {"b3_arquivos", "b3_cotahist"}


def asset_bronze(series_key: str) -> Asset:
    """Per-series bronze asset — a failed series withholds only its own."""
    return Asset(f"lakehouse://bronze/{series_key}")


def asset_ingest_done(handler: str) -> Asset:
    """Per-source marker: every series task of that source has ended (pass or fail)."""
    return Asset(f"lakehouse://ingest/{handler}")


ASSET_SILVER = Asset("lakehouse://silver/fact_observation")
ASSET_GOLD = Asset("lakehouse://gold/marts")


def _pod(
    task_id: str,
    args: list[str],
    *,
    image: str = SLIM_IMAGE,
    pool: str = INGEST_POOL,
    resources: "k8s.V1ResourceRequirements" = _RESOURCES,
    env_from: list | None = None,
    env_vars: list | None = None,
    operator: type[KubernetesPodOperator] = KubernetesPodOperator,
    **kwargs,
) -> KubernetesPodOperator:
    return operator(
        task_id=task_id,
        name=task_id.replace("_", "-"),
        namespace=NAMESPACE,
        image=image,
        cmds=["ofl"],
        arguments=args,
        env_from=_ENV_FROM + (env_from or []),
        env_vars=_POD_ENV + (env_vars or []),
        image_pull_secrets=_PULL,
        container_resources=resources,
        volumes=_S3_VOLUMES,
        volume_mounts=_S3_MOUNTS,
        security_context=_POD_SECURITY,
        container_security_context=_CONTAINER_SECURITY,
        pool=pool,
        # Don't bind the kubernetes_default connection: on Airflow 3 the KPO masks
        # the connection extra over the task-SDK msgpack channel and crashes with
        # "SerializationIterator are not supported" before the pod is built.
        # in_cluster=True is used directly instead. (Hard-won fix; do not remove.)
        kubernetes_conn_id=None,
        in_cluster=True,
        on_failure_callback=ofl_failure_alert,
        on_success_callback=ofl_clear_failure_alert,
        get_logs=True,
        is_delete_operator_pod=True,
        # Provider default is 120 s; a busy node can take longer just to start the pod,
        # and each miss burns a retry.
        startup_timeout_seconds=int(os.getenv("OFL_POD_STARTUP_TIMEOUT", "600")),
        **kwargs,
    )


registry = load_registry()
_ALL_BRONZE = [asset_bronze(s.key) for s in registry.active()]
_ALL_INGEST_DONE = []

# --- one ingestion DAG per SOURCE/handler ------------------------------------
for handler in registry.handlers():
    series = [s for s in registry.by_handler(handler) if s.is_active]
    if not series:
        continue

    dag_id = f"ofl_ingest_{handler}"
    with DAG(
        dag_id=dag_id,
        schedule="@daily",
        start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
        catchup=False,
        default_args=_DEFAULTS,
        max_active_runs=1,
        tags=["ofl", "ingestion", handler],
    ) as dag:
        # One independent task per series — no inter-task deps, so a failure or DQ
        # rejection on one series leaves the others untouched and emits only its
        # own bronze asset. Concurrency is bounded globally by the shared pool.
        # The exception is a source in _STOP_AT_THE_FIRST_FAILURE.
        stops_at_the_first_failure = handler in _STOP_AT_THE_FIRST_FAILURE
        retries = 0 if stops_at_the_first_failure else _DEFAULTS["retries"]
        operator = QuotaWaitPodOperator if stops_at_the_first_failure else KubernetesPodOperator
        tasks = [
            _pod(
                f"ingest_{s.key}",
                ["ingest", "--series", s.key],
                operator=operator,
                outlets=[asset_bronze(s.key)],
                retries=retries,
            )
            for s in series
        ]
        if stops_at_the_first_failure:
            for earlier, later in pairwise(tasks):
                earlier >> later
        # Marks the source as finished for this wave whatever the series outcomes were.
        done_asset = asset_ingest_done(handler)
        _ALL_INGEST_DONE.append(done_asset)
        tasks >> EmptyOperator(task_id="ingest_done", trigger_rule="all_done", outlets=[done_asset])
        # ingest_done always succeeds, so without this second leaf a run with failed
        # series would be reported as a success. No outlets: the scheduler resolves it
        # without starting a worker process.
        tasks >> EmptyOperator(task_id="ingest_status")

    globals()[dag_id] = dag

# --- silver: once per ingest wave (all sources finished), or on ANY bronze refresh ---
if SILVER_TRIGGER == "any":
    _silver_schedule = AssetAny(*_ALL_BRONZE) if AssetAny is not None else _ALL_BRONZE
else:
    _silver_schedule = _ALL_INGEST_DONE  # a list means "all of them"
with DAG(
    dag_id="ofl_silver",
    schedule=_silver_schedule,
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
    catchup=False,
    default_args=_DEFAULTS,
    max_active_runs=1,
    tags=["ofl", "silver"],
) as silver_dag:
    _pod(
        "conform_silver",
        ["silver"],
        image=SPARK_IMAGE,
        pool=SPARK_POOL,
        resources=_SPARK_RESOURCES,
        outlets=[ASSET_SILVER],
        execution_timeout=_SPARK_TIMEOUT,
    )

# --- gold: triggered when silver refreshes ------------------------------------
with DAG(
    dag_id="ofl_gold",
    schedule=[ASSET_SILVER],
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
    catchup=False,
    default_args=_DEFAULTS,
    max_active_runs=1,
    tags=["ofl", "gold"],
) as gold_dag:
    _gold = _pod("build_gold_marts", ["gold"], outlets=[ASSET_GOLD])
    if PUBLISH_BUCKET or PUBLISH_SECRET:
        # Reads gold, writes only to the public bucket. Its failure does not withhold the
        # gold asset: the marts are built either way and the last snapshot stays published.
        _gold >> _pod(
            "publish_snapshot",
            ["publish"],
            env_vars=[
                k8s.V1EnvVar(name=name, value=value)
                for name, value in (
                    ("OFL_PUBLISH_BUCKET", PUBLISH_BUCKET),
                    ("OFL_PUBLISH_FIRST_RUN", PUBLISH_FIRST_RUN),
                )
                if value
            ],
            env_from=(
                [k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name=PUBLISH_SECRET))]
                if PUBLISH_SECRET
                else []
            ),
        )

# --- the list behind the alert for a series that never runs -------------------
with DAG(
    dag_id="ofl_expected_series",
    # In the evening, away from the collections of midnight. A series retired before this hour leaves the list
    # before the alert for a silent series, which waits 26 hours from its last collection. After a release later
    # in the evening that retires a series, run this DAG by hand.
    schedule="20 22 * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
    catchup=False,
    default_args=_DEFAULTS,
    max_active_runs=1,
    tags=["ofl", "alerts"],
) as expected_series_dag:
    # Airflow's own pool, which always exists: a stuck ingest queue is what the list helps to detect, so the
    # list must not wait in it.
    _pod("push_expected_series", ["expected-series"], pool="default_pool", resources=_EXPECTED_SERIES_RESOURCES)

# --- manual full-rebuild button (idempotent) ----------------------------------
with DAG(
    dag_id="ofl_backfill",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
    catchup=False,
    default_args=_DEFAULTS,
    tags=["ofl", "backfill", "manual"],
) as backfill_dag:
    # A retry would start the request count again and collect every source a second time.
    ingest_all = _pod("ingest_all", ["ingest"], execution_timeout=_SPARK_TIMEOUT, retries=0)
    silver = _pod(
        "silver",
        ["silver"],
        image=SPARK_IMAGE,
        pool=SPARK_POOL,
        resources=_SPARK_RESOURCES,
        execution_timeout=_SPARK_TIMEOUT,
    )
    gold = _pod("gold", ["gold"])
    ingest_all >> silver >> gold
