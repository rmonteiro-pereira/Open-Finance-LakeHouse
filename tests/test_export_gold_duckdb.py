"""Which marts the local export takes when none is named, and when some are."""

import importlib.util
from pathlib import Path

import pytest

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


PRIVATE_MARTS = {
    "mart_bond_secondary_daily",
    "mart_copom_decision_eve",
    "mart_copom_meeting_daily",
    "mart_copom_option_prices",
    "mart_di_curve_points",
    "mart_di_curve_slope",
    "mart_equity_daily",
    "mart_futures_curve",
    "mart_open_interest",
    "mart_rate_futures_curve_terms",
    "mart_rate_futures_daily",
    "mart_yield_curve",
}


def test_the_default_export_leaves_out_every_private_mart(exported, tmp_path):
    assert export_gold_duckdb.main(["--out-dir", str(tmp_path)]) == 0
    assert set(MODELS) - set(exported) == PRIVATE_MARTS


def test_private_marts_are_exported_only_on_request(exported, tmp_path):
    assert export_gold_duckdb.main(["--out-dir", str(tmp_path), "--include-private"]) == 0
    assert exported == MODELS


def test_naming_a_private_mart_is_not_enough(exported, tmp_path):
    named = ["--out-dir", str(tmp_path), "--marts", "mart_fx", "mart_equity_daily"]
    with pytest.raises(SystemExit):
        export_gold_duckdb.main(named)
    assert exported == []
    assert export_gold_duckdb.main([*named, "--include-private"]) == 0
    assert exported == ["mart_fx", "mart_equity_daily"]
