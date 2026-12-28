"""The shape of the DAGs, read with stand-ins for Airflow so that it is checked without installing it."""

import importlib
import sys
from pathlib import Path
from types import ModuleType
from unittest.mock import MagicMock

import pytest

from ofl.registry import load_registry

DAGS_DIR = Path(__file__).resolve().parents[1] / "orchestration" / "airflow" / "dags"
DEFAULT_RETRIES = 2
# The files that import Airflow.
_DAG_MODULES = ("ofl_dags", "_quota_wait")


class _Dag:
    current = None

    def __init__(self, dag_id, default_args, schedule, **_options):
        self.dag_id = dag_id
        self.schedule = schedule
        self.default_args = default_args
        self.tasks = {}

    def __enter__(self):
        _Dag.current = self
        return self

    def __exit__(self, *_error):
        _Dag.current = None


class _Task:
    """An operator: keeps its command, pool, retries and trigger rule, and the tasks it waits for."""

    def __init__(self, task_id, retries=None, trigger_rule="all_success", **options):
        dag = _Dag.current
        self.task_id = task_id
        self.retries = dag.default_args["retries"] if retries is None else retries
        self.trigger_rule = trigger_rule
        self.arguments = options.get("arguments")
        self.pool = options.get("pool")
        self.waits_for = set()
        dag.tasks[task_id] = self

    def __rshift__(self, later):
        later.waits_for.add(self.task_id)
        return later

    def __rrshift__(self, earlier_tasks):
        self.waits_for.update(task.task_id for task in earlier_tasks)
        return self


@pytest.fixture
def ofl_dags(monkeypatch):
    stand_ins = {
        "airflow": {"DAG": _Dag},
        "airflow.exceptions": {"AirflowException": Exception},
        "airflow.sdk": {"Asset": MagicMock(), "AssetAny": MagicMock()},
        "airflow.providers.cncf.kubernetes.operators.pod": {"KubernetesPodOperator": _Task},
        "airflow.providers.standard.operators.empty": {"EmptyOperator": _Task},
        "kubernetes.client": {"models": MagicMock()},
        "kubernetes.client.exceptions": {"ApiException": Exception},
        "pendulum": {"duration": MagicMock(), "datetime": MagicMock()},
    }
    for name, attributes in stand_ins.items():
        module = ModuleType(name)
        vars(module).update(attributes)
        monkeypatch.setitem(sys.modules, name, module)
    monkeypatch.syspath_prepend(str(DAGS_DIR))
    for name in _DAG_MODULES:
        monkeypatch.delitem(sys.modules, name, raising=False)
    yield importlib.import_module("ofl_dags")
    # Another test may import the same files with the real Airflow.
    for name in _DAG_MODULES:
        sys.modules.pop(name, None)


def _series_tasks(ofl_dags, handler):
    tasks = getattr(ofl_dags, f"ofl_ingest_{handler}").tasks
    return [task for name, task in tasks.items() if name not in {"ingest_done", "ingest_status"}]


def test_the_b3_portal_is_not_asked_again_after_a_failure(ofl_dags):
    first, second = _series_tasks(ofl_dags, "b3_arquivos")
    assert [task.retries for task in (first, second)] == [0, 0]
    assert second.waits_for == {first.task_id}
    assert second.trigger_rule == "all_success"
    # The quotes feed the interest rate pages, so nothing else of B3 may hold them back.
    assert first.task_id == "ingest_b3_deriv_quotes"


def test_the_b3_portal_does_not_hold_silver_back(ofl_dags):
    done = ofl_dags.ofl_ingest_b3_arquivos.tasks["ingest_done"]
    assert done.trigger_rule == "all_done"


def test_b3s_yearly_files_are_not_asked_for_again_after_a_failure(ofl_dags):
    (task,) = _series_tasks(ofl_dags, "b3_cotahist")
    assert (task.retries, task.waits_for) == (0, set())


def test_the_series_of_the_other_sources_stay_apart_and_keep_their_retries(ofl_dags):
    b3_sites = {"b3_arquivos", "b3_cotahist"}
    others = {series.handler for series in load_registry().active()} - b3_sites
    for handler in others:
        for task in _series_tasks(ofl_dags, handler):
            assert (task.retries, task.waits_for) == (DEFAULT_RETRIES, set()), task.task_id


def test_only_b3s_sites_get_a_second_try_for_a_pod_without_room(ofl_dags):
    for handler in {series.handler for series in load_registry().active()}:
        expected = "QuotaWaitPodOperator" if handler in {"b3_arquivos", "b3_cotahist"} else "_Task"
        for task in _series_tasks(ofl_dags, handler):
            assert type(task).__name__ == expected, task.task_id


def test_the_full_rebuild_is_not_retried(ofl_dags):
    assert ofl_dags.backfill_dag.tasks["ingest_all"].retries == 0


def test_the_list_of_expected_series_waits_for_no_collection(ofl_dags):
    dag = ofl_dags.expected_series_dag
    (task,) = dag.tasks.values()
    assert task.arguments == ["expected-series"]
    assert (dag.schedule, task.waits_for) == ("20 22 * * *", set())
    assert task.pool == "default_pool"
