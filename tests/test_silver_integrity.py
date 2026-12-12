"""Offline checks for ingest provenance and the silver price update policy."""

import json
from datetime import date

import duckdb
import polars as pl
import pytest
from deltalake import DeltaTable

from ofl.ingestion import bacen, landing
from ofl.registry import load_registry
from ofl.transform.spark.silver import _OHLCV, _security_price_updates


@pytest.mark.parametrize("sgs_id", [13621, 3545])
def test_reserves_ingest_records_identity_and_upgrades_legacy_bronze(monkeypatch, tmp_path, sgs_id):
    series = load_registry().series["reservas_internacionais"].model_copy(update={"sgs_id": sgs_id})
    path = str(tmp_path / "reserves")
    frame = pl.DataFrame({"date": [date(2025, 1, 2)], "value": [10.0]})
    monkeypatch.setattr(landing, "bronze_uri", lambda *_args: path)
    monkeypatch.setattr(landing, "delta_storage_options", dict)
    monkeypatch.setattr(
        "ofl.platform.metrics.record_ingest_success", lambda *_args, **_kwargs: None
    )
    landing.land_bronze(series, frame)
    assert "sgs_id" not in DeltaTable(path).schema().to_arrow().names
    calls = []

    def fetch(identity, *, since, require_complete):
        calls.append((identity, since, require_complete))
        return frame

    monkeypatch.setattr(bacen, "fetch_sgs", fetch)
    for _ in range(2):
        bacen.ingest_bacen_sgs(series)
        actual = pl.from_arrow(DeltaTable(path).to_pyarrow_table()).to_dicts()
        assert len(actual) == 1
        assert actual[0]["sgs_id"] == sgs_id
        assert actual[0]["snapshot_complete"] is True
        assert actual[0]["snapshot_rows"] == len(actual)
    assert calls == [(sgs_id, date.fromisoformat(series.start_date), True)] * 2


def test_reserves_failed_window_never_lands_partial_snapshot(monkeypatch):
    series = load_registry().series["reservas_internacionais"]
    replies = [("ok", [{"data": "02/01/2025", "valor": "10.0"}])] + [("error", None)] * 3
    monkeypatch.setattr(bacen, "_get_window", lambda *_args: replies.pop(0))
    monkeypatch.setattr(bacen.time, "sleep", lambda *_args: None)
    landed = []
    monkeypatch.setattr(bacen, "land_bronze", lambda *_args: landed.append(True))
    with pytest.raises(RuntimeError, match="13621"):
        bacen.ingest_bacen_sgs(series)
    assert landed == []


@pytest.mark.parametrize("provider", ["b3_cotahist", "yahoo"])
def test_price_update_expressions_preserve_only_cotahist_known_fields(provider):
    updates = _security_price_updates([*_OHLCV, "source", "load_id"])
    with duckdb.connect() as connection:
        result = connection.execute(
            "SELECT "
            + ", ".join(f"{expression} AS {column}" for column, expression in updates.items())
            + " FROM (SELECT NULL::DOUBLE AS open, 42.0 AS high, NULL::DOUBLE AS low, "
            "40.0 AS close, NULL::DOUBLE AS volume, ? AS source, 'new' AS load_id) s "
            "CROSS JOIN (SELECT 38.0 AS open, 39.0 AS high, NULL::DOUBLE AS low, "
            "38.8 AS close, 500.0 AS volume) t",
            [provider],
        ).fetchone()
    expected = (
        (38.0, 42.0, None, 40.0, 500.0)
        if provider == "b3_cotahist"
        else (None, 42.0, None, 40.0, None)
    )
    assert result == (*expected, provider, "new")


@pytest.mark.parametrize("empty_status", [200, 404])
@pytest.mark.parametrize("completed_windows", [0, 1, 3], ids=["latest", "internal", "floor"])
def test_reserves_empty_window_preserves_existing_bronze(
    monkeypatch, tmp_path, empty_status, completed_windows
):
    class SnapshotDate(date):
        @classmethod
        def today(cls):
            return cls(2026, 12, 4)

    monkeypatch.setattr(bacen, "date", SnapshotDate)
    series = load_registry().series["reservas_internacionais"]
    path = str(tmp_path / "reserves")
    frame = pl.DataFrame({"date": [date(2026, 1, 2)], "value": [20.0]})
    monkeypatch.setattr(landing, "bronze_uri", lambda *_args: path)
    monkeypatch.setattr(landing, "delta_storage_options", dict)
    monkeypatch.setattr(
        "ofl.platform.metrics.record_ingest_success", lambda *_args, **_kwargs: None
    )
    landing.land_bronze(series, frame)
    previous = DeltaTable(path).to_pyarrow_table()
    previous_version = DeltaTable(path).version()
    requests = []

    def reply(_url, *, params, timeout):
        requests.append(params)
        response = bacen.requests.Response()
        has_data = len(requests) <= completed_windows or len(requests) == completed_windows + 2
        response.status_code = 200 if has_data else empty_status
        if has_data:
            payload = [{"data": params["dataFinal"], "valor": "99.0"}]
        else:
            payload = []
        response._content = json.dumps(payload).encode()
        return response

    monkeypatch.setattr(bacen.requests, "get", reply)
    with pytest.raises(RuntimeError, match="SGS series 13621.*empty"):
        bacen.ingest_bacen_sgs(series)
    assert DeltaTable(path).version() == previous_version
    assert DeltaTable(path).to_pyarrow_table().equals(previous)
    assert len(requests) == completed_windows + 1
