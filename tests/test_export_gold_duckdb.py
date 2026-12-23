"""Which marts the local export takes when none is named, and when some are."""

import importlib.util
from pathlib import Path

import pytest

from ofl.transform.gold.computed_tables import RATE_FUTURES_MARTS
from ofl.transform.gold.runner import MODELS

SCRIPT = Path(__file__).parents[1] / "tools/export_gold_duckdb.py"


def _load_script():
    spec = importlib.util.spec_from_file_location("export_gold_duckdb", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


export_gold_duckdb = _load_script()


@pytest.fixture
def exported(monkeypatch) -> list[str]:
    """The marts the command asks for, without reading the storage."""
    names = []

    def record_marts(marts, out_dir, *, parquet):
        names.extend(marts)
        return {name: ("ok", 1) for name in marts}

    monkeypatch.setattr(export_gold_duckdb, "export", record_marts)
    return names


def test_the_default_export_leaves_out_only_the_curves_of_b3_futures(exported, tmp_path):
    assert export_gold_duckdb.main(["--out-dir", str(tmp_path)]) == 0
    assert set(MODELS) - set(exported) == set(RATE_FUTURES_MARTS)


def test_a_mart_left_out_by_default_can_be_named(exported, tmp_path):
    assert export_gold_duckdb.main(["--out-dir", str(tmp_path), "--marts", *RATE_FUTURES_MARTS]) == 0
    assert exported == list(RATE_FUTURES_MARTS)
