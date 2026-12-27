"""Task pods of the OFL DAGs, as midgard's restricted namespace and platform S3 Secret need them."""

import importlib
import sys
from pathlib import Path

import pytest

pytest.importorskip("airflow.providers.cncf.kubernetes")

DAGS_DIR = Path(__file__).resolve().parents[1] / "orchestration" / "airflow" / "dags"


@pytest.fixture
def ofl_dags(monkeypatch):
    monkeypatch.setenv("OFL_S3_SECRET", "ofl-s3-creds")
    monkeypatch.syspath_prepend(str(DAGS_DIR))
    sys.modules.pop("ofl_dags", None)
    return importlib.import_module("ofl_dags")


def test_task_pod_meets_the_restricted_level_and_reads_platform_s3_keys(ofl_dags):
    task = ofl_dags._pod("probe", ["ingest", "--series", "selic"])

    assert task.security_context.run_as_user == 10001
    assert task.security_context.run_as_non_root is True
    assert task.container_security_context.allow_privilege_escalation is False
    assert task.container_security_context.capabilities.drop == ["ALL"]

    keys = {env.name: env.value_from.secret_key_ref.key for env in task.env_vars if env.value_from}
    assert keys["MINIO_ENDPOINT"] == "S3_ENDPOINT"
    assert keys["MINIO_USER"] == "S3_ACCESS_KEY_ID"
    assert [mount.mount_path for mount in task.volume_mounts] == ["/etc/ofl/s3"]
    secrets_from = [source.secret_ref.name for source in task.env_from]
    assert "ofl-s3-creds" in secrets_from
    assert "minio-creds" not in secrets_from


def test_publish_task_passes_first_public_run(monkeypatch):
    monkeypatch.setenv("OFL_PUBLISH_BUCKET", "public-snapshots")
    monkeypatch.setenv("OFL_PUBLISH_FIRST_RUN", "20261214T000000Z")
    monkeypatch.syspath_prepend(str(DAGS_DIR))
    sys.modules.pop("ofl_dags", None)
    module = importlib.import_module("ofl_dags")
    task = module.gold_dag.get_task("publish_snapshot")
    environment = {item.name: item.value for item in task.env_vars}
    assert environment["OFL_PUBLISH_FIRST_RUN"] == "20261214T000000Z"
    assert environment["OFL_PUBLISH_BUCKET"] == "public-snapshots"


def test_the_full_rebuild_is_not_retried_because_a_retry_restarts_the_request_count(ofl_dags):
    assert ofl_dags.backfill_dag.get_task("ingest_all").retries == 0
    assert ofl_dags.backfill_dag.get_task("gold").retries > 0


def test_every_task_clears_its_failure_alert_on_success(ofl_dags):
    dags = (ofl_dags.silver_dag, ofl_dags.gold_dag, ofl_dags.backfill_dag, ofl_dags.expected_series_dag)
    for dag in dags:
        for task in dag.tasks:
            assert task.on_success_callback, task.task_id


def test_the_list_of_expected_series_leaves_the_quota_to_the_collections(ofl_dags):
    task = ofl_dags.expected_series_dag.get_task("push_expected_series")

    # The namespace keeps 256 MiB free next to four collections, the news and the letters.
    assert task.container_resources.limits == {"cpu": "100m", "memory": "256Mi"}
