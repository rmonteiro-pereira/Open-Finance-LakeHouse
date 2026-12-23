"""Public snapshot: licence tiers decide what leaves, and the pointers only move on success."""

import hashlib
import json

import duckdb
import pytest
from pyarrow import parquet

from ofl.attribution import attribution
from ofl.cruzeiro.snapshot_contract import Manifest
from ofl.publish import (
    MART_INPUTS,
    SCREEN_ONLY_SLICES,
    SITE_SLICES,
    UNRELEASED_MARTS,
    LocalTarget,
    PublishError,
    mart_tier,
    publish,
)
from ofl.registry import load_registry
from ofl.transform.gold.computed_tables import COPOM_EXPECTATION_MARTS
from ofl.transform.gold.runner import MODELS


@pytest.fixture
def registry():
    return load_registry("sources/registry.yml")


@pytest.fixture
def con():
    """Three marts (open, derived, private) and a fact table with an open and a private series."""
    con = duckdb.connect()
    con.execute(
        "CREATE TABLE mart_macro_dashboard AS SELECT * FROM (VALUES "
        "(DATE '2024-01-01', 11.75, 0.42), (DATE '2024-02-01', 11.25, 0.83)) t(month, selic_target, ipca_mom)"
    )
    con.execute(
        "CREATE TABLE mart_inflation_panel AS SELECT * FROM (VALUES "
        "(DATE '2024-02-01', 0.83, -0.52)) t(month, ipca_mom, igpm_mom)"
    )
    # One B3 COTAHIST row and one Yahoo row: only the first may reach the site slice.
    con.execute(
        "CREATE TABLE mart_equity_daily AS SELECT * FROM (VALUES "
        "('PETR4', DATE '2024-02-01', 'b3_cotahist', 37.9, 38.4, 37.5, 38.1, 1000.0, 0.5), "
        "('^GSPC', DATE '2024-02-01', 'yahoo_global', 4900.0, 4950.0, 4890.0, 4940.0, 0.0, 0.8)) "
        "t(symbol, date, source, open, high, low, close, volume, daily_return_pct)"
    )
    con.execute("CREATE TABLE mart_fx (series_id VARCHAR, date DATE, rate DOUBLE)")
    con.execute(
        "CREATE TABLE fact_observation AS SELECT * FROM (VALUES "
        "('selic', DATE '2024-01-02', 0.043), ('selic', DATE '2024-01-03', 0.043), "
        "('anbima_ima_b', DATE '2024-01-02', 9000.0), "
        "('yahoo_global', DATE '2024-01-02', 5000.0)) t(series_id, date, value)"
    )
    yield con
    con.close()


def _publish(con, tmp_path, registry, **kwargs):
    return publish(
        con,
        LocalTarget(tmp_path),
        registry=registry,
        relation=lambda _layer, table: table,
        **kwargs,
    )


def test_every_mart_declares_inputs_known_to_the_registry(registry):
    assert set(MART_INPUTS) == set(MODELS)
    for mart, inputs in MART_INPUTS.items():
        assert set(inputs) <= set(registry.series), mart


def test_a_snapshot_never_names_an_unreleased_mart_although_its_licence_is_open(
    con, tmp_path, registry, monkeypatch
):
    assert UNRELEASED_MARTS <= set(MODELS)
    monkeypatch.setattr("ofl.publish.UNRELEASED_MARTS", frozenset({"mart_treasury_curve_terms"}))
    assert mart_tier("mart_treasury_curve_terms", registry) == "open"
    con.execute("CREATE TABLE mart_treasury_curve_terms AS SELECT DATE '2026-12-09' AS trade_date")
    _publish(con, tmp_path, registry, run_id="r1")
    written = [path for path in tmp_path.rglob("*") if path.is_file()]
    assert [path for path in written if "mart_treasury_curve_terms" in path.name] == []
    texts = [path.read_text() for path in written if path.suffix == ".json"]
    assert texts and not any("mart_treasury_curve_terms" in text for text in texts)


FUTURES_TABLES = {
    "mart_rate_futures_curve_terms": (
        "SELECT DATE '2026-03-03' - day::INTEGER AS trade_date, years::INTEGER AS term_years, "
        "DATE '2030-01-02' AS term_date, 77.125 AS nominal_rate, 7.5 AS real_rate, "
        "5.5 AS implied_inflation, 'x' AS internal_column FROM range(2) days(day), range(5, 2, -1) terms(years)"
    ),
    "mart_rate_futures_daily": (
        "SELECT DATE '2026-03-03' - day::INTEGER AS trade_date, 'DI1F' || year::VARCHAR AS symbol, "
        "DATE '2030-01-02' AS expiry, 900::INTEGER AS business_days, 77.125 AS rate, 12000::BIGINT AS contracts_traded, "
        "'nominal' AS drawn_on_curve, NULL::DOUBLE AS implied_inflation, 77.5 AS forward_rate "
        "FROM range(2) days(day), range(32, 28, -1) years(year)"
    ),
}


def _create_futures(con):
    for mart, select in FUTURES_TABLES.items():
        con.execute(f"CREATE TABLE {mart} AS {select}")


def test_a_publication_writes_nothing_of_the_curves_of_b3_futures(con, tmp_path, registry):
    assert set(FUTURES_TABLES) <= UNRELEASED_MARTS
    _create_futures(con)
    _publish(con, tmp_path, registry, run_id="r1")

    written = [path for path in tmp_path.rglob("*") if path.is_file()]
    assert written
    assert [path for path in written if "rate_futures" in path.name] == []
    for path in written:
        assert b"rate_futures" not in path.read_bytes(), path


def test_the_files_that_the_public_address_must_refuse_are_those_with_b3_data():
    assert set(SCREEN_ONLY_SLICES) == {
        "mart_equity_daily",
        *FUTURES_TABLES,
        *COPOM_EXPECTATION_MARTS,
    }


def test_once_released_the_curves_of_b3_futures_leave_only_as_slices_for_the_screen(
    con, tmp_path, registry, monkeypatch
):
    monkeypatch.setattr("ofl.publish.UNRELEASED_MARTS", frozenset())
    _create_futures(con)
    manifest = _publish(con, tmp_path, registry, run_id="r1")

    for mart in FUTURES_TABLES:
        assert mart_tier(mart, registry) == "private"
        assert MART_INPUTS[mart] == (SITE_SLICES[mart].source,)
        entry = next(item for item in manifest["marts"] if item["name"] == mart)
        assert (entry["redistribution"], entry["download"]) == ("derived", False)
        assert entry["inputs"] == ["b3_deriv_quotes"]
        table = parquet.read_table(tmp_path / entry["path"])
        assert tuple(table.column_names) == SITE_SLICES[mart].columns
        order = [tuple(row.values())[:2] for row in table.to_pylist()]
        assert order == sorted(order)
    assert "internal_column" not in SITE_SLICES["mart_rate_futures_curve_terms"].columns
    assert "business_days" not in SITE_SLICES["mart_rate_futures_daily"].columns


def test_a_slice_without_a_source_column_refuses_a_mart_of_several_sources(
    con, tmp_path, registry, monkeypatch
):
    monkeypatch.setattr("ofl.publish.UNRELEASED_MARTS", frozenset())
    _create_futures(con)
    monkeypatch.setitem(MART_INPUTS, "mart_rate_futures_daily", ("b3_deriv_quotes", "b3_oi"))
    manifest = _publish(con, tmp_path, registry, run_id="r1")
    assert {"name": "mart_rate_futures_daily", "reason": "private"} in manifest["skipped"]
    assert list(tmp_path.rglob("mart_rate_futures_daily*")) == []


def test_tiers_come_from_the_source_and_the_most_restrictive_wins(registry):
    assert registry.series["selic"].redistribution == "open"
    for unconfirmed in ("igp_m", "igp_di", "igp_10", "ipc_fipe", "cdi", "cdi_anual"):
        assert registry.series[unconfirmed].redistribution == "derived"
    assert registry.series["b3_oi"].redistribution == "private"
    assert registry.series["yahoo_global"].redistribution == "private"
    assert mart_tier("mart_macro_dashboard", registry) == "open"
    assert mart_tier("mart_inflation_panel", registry) == "derived"
    for from_b3 in ("futures_curve", "open_interest", "di_curve_points", "di_curve_slope"):
        assert mart_tier(f"mart_{from_b3}", registry) == "private"
    # One Yahoo input makes the whole equity mart private; ANBIMA's sandbox does the same to the curve.
    assert mart_tier("mart_equity_daily", registry) == "private"
    assert mart_tier("mart_yield_curve", registry) == "private"
    assert mart_tier("mart_not_declared", registry) == "private"


def test_snapshot_holds_only_what_may_be_shown(con, tmp_path, registry):
    manifest = _publish(con, tmp_path, registry, run_id="r1")

    published = {m["name"]: m for m in manifest["marts"]}
    assert set(published) == {"mart_macro_dashboard", "mart_inflation_panel", "mart_equity_daily"}
    assert published["mart_macro_dashboard"]["download"] is True
    assert published["mart_inflation_panel"]["download"] is False
    assert not (tmp_path / published["mart_inflation_panel"]["path"]).exists()
    assert (
        published["mart_macro_dashboard"]
        | {"rows": 2, "min_date": "2024-01-01", "max_date": "2024-02-01"}
        == (published["mart_macro_dashboard"])
    )

    reasons = {s["name"]: s["reason"] for s in manifest["skipped"]}
    assert reasons["mart_fx"] == "empty"
    assert reasons["mart_real_interest"] == "missing"

    for mart in (item for item in manifest["marts"] if item["download"]):
        body = (tmp_path / mart["path"]).read_bytes()
        assert hashlib.sha256(body).hexdigest() == mart["sha256"]
        assert len(body) == mart["bytes"]

    observations = tmp_path / manifest["observations"]["path"]
    series = duckdb.sql(
        f"SELECT DISTINCT series_id FROM read_parquet('{observations.as_posix()}')"
    ).fetchall()
    assert series == [("selic",)]

    catalog = {
        s["key"]: s for s in json.loads((tmp_path / manifest["catalog"]).read_text())["series"]
    }
    assert (
        catalog["selic"] | {"rows": 2, "first_date": "2024-01-02", "last_date": "2024-01-03"}
        == catalog["selic"]
    )
    paused_anbima = {"anbima", "anbima_ima_b", "anbima_ima_b5", "anbima_irf_m"}
    assert paused_anbima <= registry.series.keys()
    assert paused_anbima.isdisjoint(catalog)
    assert registry.series["yahoo_global"].is_active
    assert catalog["yahoo_global"]["rows"] is None

    latest = json.loads((tmp_path / "latest.json").read_text())
    assert latest["manifest"] == "snapshots/r1/manifest.json"
    assert json.loads((tmp_path / latest["manifest"]).read_text()) == manifest


def test_old_snapshots_are_pruned(con, tmp_path, registry):
    for run_id in ("r1", "r2", "r3"):
        _publish(con, tmp_path, registry, run_id=run_id, keep=2)

    index = json.loads((tmp_path / "index.json").read_text())
    assert {s["run_id"] for s in index["snapshots"]} == {"r2", "r3"}
    assert not list((tmp_path / "snapshots/r1").rglob("*.parquet"))
    assert (tmp_path / "snapshots/r3/manifest.json").exists()


def test_nothing_publishable_leaves_the_previous_snapshot_latest(con, tmp_path, registry):
    _publish(con, tmp_path, registry, run_id="r1")
    con.execute(
        "DROP TABLE mart_macro_dashboard; DROP TABLE mart_inflation_panel; DROP TABLE mart_equity_daily"
    )

    with pytest.raises(PublishError):
        _publish(con, tmp_path, registry, run_id="r2")

    assert json.loads((tmp_path / "latest.json").read_text())["run_id"] == "r1"
    assert not (tmp_path / "snapshots/r2").exists()


def test_target_is_a_folder_or_a_bucket_on_the_lakehouse_store(tmp_path, monkeypatch):
    from ofl.publish import S3Target, default_target

    for name in (
        "OFL_PUBLISH_DIR",
        "OFL_PUBLISH_BUCKET",
        "OFL_PUBLISH_ENDPOINT",
        "OFL_PUBLISH_ACCESS_KEY",
    ):
        monkeypatch.delenv(name, raising=False)
    with pytest.raises(PublishError, match="OFL_PUBLISH_BUCKET"):
        default_target()

    # Only the bucket named: same store and credentials as the lakehouse.
    monkeypatch.setenv("OFL_PUBLISH_BUCKET", "ofl-public")
    target = default_target()
    assert isinstance(target, S3Target)
    assert target.bucket == "ofl-public"
    assert target.s3.meta.endpoint_url == "http://localhost:9000"

    monkeypatch.setenv("OFL_PUBLISH_ENDPOINT", "https://elsewhere.example")
    assert default_target().s3.meta.endpoint_url == "https://elsewhere.example"

    monkeypatch.setenv("OFL_PUBLISH_DIR", str(tmp_path))
    assert isinstance(default_target(), LocalTarget)


def test_downloaded_files_and_manifest_credit_the_same_inputs(con, tmp_path, registry):
    manifest = _publish(con, tmp_path, registry, run_id="r1")
    for descriptor in [*manifest["marts"], manifest["observations"]]:
        credits = descriptor["attribution"]
        inputs = descriptor.get("inputs") or sorted(
            item.key for item in registry.active() if item.redistribution == "open"
        )
        assert credits == {
            key: attribution(registry.series[key].handler, key).model_dump() for key in inputs
        }
        if descriptor.get("download", True):
            metadata = parquet.read_metadata(tmp_path / descriptor["path"]).metadata
            assert json.loads(metadata[b"attribution"]) == credits
    assert registry.series["b3_cotahist"].redistribution == "private"


@pytest.mark.parametrize("keep", [1, 3])
def test_hidden_runs_are_neither_listed_nor_deleted(con, tmp_path, registry, monkeypatch, keep):
    for run_id in ("r1", "r2", "r3"):
        _publish(con, tmp_path, registry, run_id=run_id)
    protected = {
        path: path.read_bytes() for path in (tmp_path / "snapshots/r1").rglob("*") if path.is_file()
    }
    monkeypatch.setenv("OFL_PUBLISH_FIRST_RUN", "r2")
    for run_id in ("r4", "r5"):
        _publish(con, tmp_path, registry, run_id=run_id, keep=keep)
    index = json.loads((tmp_path / "index.json").read_text())
    expected = {"r2", "r3", "r4", "r5"}
    assert {item["run_id"] for item in index["snapshots"]} == set(sorted(expected)[-keep:])
    assert all(path.read_bytes() == contents for path, contents in protected.items())
    assert json.loads((tmp_path / "latest.json").read_text())["run_id"] == "r5"


def test_a_withdrawn_run_cannot_be_published_again(con, tmp_path, registry, monkeypatch):
    for run_id in ("r1", "r2"):
        _publish(con, tmp_path, registry, run_id=run_id)
    before = {path: path.read_bytes() for path in tmp_path.rglob("*") if path.is_file()}
    monkeypatch.setenv("OFL_PUBLISH_FIRST_RUN", "r2")

    with pytest.raises(PublishError, match="older than OFL_PUBLISH_FIRST_RUN"):
        _publish(con, tmp_path, registry, run_id="r1")
    assert {path: path.read_bytes() for path in tmp_path.rglob("*") if path.is_file()} == before


def test_equity_slice_releases_only_b3_daily_prices(con, tmp_path, registry):
    manifest = _publish(con, tmp_path, registry, run_id="r1")

    equity = next(m for m in manifest["marts"] if m["name"] == "mart_equity_daily")
    # Shown on the site but not offered by the API as a download.
    assert equity["redistribution"] == "derived"
    assert equity["download"] is False
    assert equity["inputs"] == ["b3_cotahist"]
    assert equity["attribution"] == {
        "b3_cotahist": attribution("b3_cotahist", "b3_cotahist").model_dump()
    }
    assert "não comercial" in equity["attribution"]["b3_cotahist"]["condition"]

    table = parquet.read_table(tmp_path / equity["path"])
    assert table.column_names == ["symbol", "date", "open", "high", "low", "close", "volume"]
    assert table.column("symbol").to_pylist() == ["PETR4"]
    assert hashlib.sha256((tmp_path / equity["path"]).read_bytes()).hexdigest() == equity["sha256"]


def test_equity_mart_without_source_is_skipped_and_never_written(con, tmp_path, registry):
    con.execute("DROP TABLE mart_equity_daily")
    con.execute(
        "CREATE TABLE mart_equity_daily AS SELECT 'PETR4' AS symbol, DATE '2024-02-01' AS date, 38.1 AS close"
    )

    manifest = _publish(con, tmp_path, registry, run_id="r1")

    reasons = {s["name"]: s["reason"] for s in manifest["skipped"]}
    assert reasons["mart_equity_daily"] == "missing"
    assert not (tmp_path / "snapshots/r1/marts/mart_equity_daily.parquet").exists()


def test_manifest_with_the_slice_is_accepted_by_the_api_contract(con, tmp_path, registry):
    manifest = _publish(con, tmp_path, registry, run_id="r1")

    parsed = Manifest.model_validate_json((tmp_path / "snapshots/r1/manifest.json").read_text())
    equity = next(table for table in parsed.marts if table.name == "mart_equity_daily")
    assert equity.redistribution == "derived"
    assert equity.download is False
    assert manifest["run_id"] == "r1"


COPOM_TABLES = {
    "mart_copom_meeting_daily": (
        "SELECT DATE '2026-03-03' - day::INTEGER AS trade_date, 'R' || number::VARCHAR || '/2026' AS meeting, "
        "DATE '2026-03-18' AS meeting_date, 77.125 AS di_rate, NULL::VARCHAR AS di_missing, "
        "0.5 AS largest_fit_error, 1.0 AS cut, 2.0 AS keep, 3.0 AS hike, 6.0 AS total, "
        "10::BIGINT AS contracts_traded, NULL::VARCHAR AS chance_missing, 'x' AS internal_column "
        "FROM range(2) days(day), range(4, 1, -1) numbers(number)"
    ),
    "mart_copom_option_prices": (
        "SELECT DATE '2026-03-03' - day::INTEGER AS trade_date, 'R2/2026' AS meeting, "
        "change::INTEGER AS change, 77.125 AS price, 'x' AS internal_column "
        "FROM range(2) days(day), range(50, -50, -25) changes(change)"
    ),
    "mart_copom_decision_eve": (
        "SELECT 'R1/2026' AS meeting, DATE '2026-01-27' AS trade_date, DATE '2026-01-16' AS survey_date, "
        "15.0 AS di_rate, NULL::VARCHAR AS di_missing, 77.125 AS chance, NULL::VARCHAR AS chance_missing"
    ),
}


def _create_copom(con):
    assert set(COPOM_TABLES) == set(COPOM_EXPECTATION_MARTS)
    for mart, select in COPOM_TABLES.items():
        con.execute(f"CREATE TABLE {mart} AS {select}")


def test_a_publication_writes_nothing_of_what_b3_prices_say_of_the_copom(con, tmp_path, registry):
    assert set(COPOM_EXPECTATION_MARTS) <= UNRELEASED_MARTS
    _create_copom(con)
    _publish(con, tmp_path, registry, run_id="r1")

    written = [path for path in tmp_path.rglob("*") if path.is_file()]
    assert written
    for path in written:
        assert path.stem not in COPOM_EXPECTATION_MARTS
        body = path.read_bytes()
        assert not any(mart.encode() in body for mart in COPOM_EXPECTATION_MARTS), path


def test_once_released_the_copom_marts_leave_only_as_slices_for_the_screen(
    con, tmp_path, registry, monkeypatch
):
    monkeypatch.setattr("ofl.publish.UNRELEASED_MARTS", frozenset())
    _create_copom(con)
    manifest = _publish(con, tmp_path, registry, run_id="r1")

    for mart in COPOM_EXPECTATION_MARTS:
        assert mart_tier(mart, registry) == "private"
        entry = next(item for item in manifest["marts"] if item["name"] == mart)
        assert (entry["redistribution"], entry["download"]) == ("derived", False)
        assert set(entry["inputs"]) == set(MART_INPUTS[mart]) == set(entry["attribution"])
        table = parquet.read_table(tmp_path / entry["path"])
        assert tuple(table.column_names) == SITE_SLICES[mart].columns
        assert "internal_column" not in table.column_names
    meetings = parquet.read_table(tmp_path / "snapshots/r1/marts/mart_copom_meeting_daily.parquet")
    order = [(row["trade_date"], row["meeting"]) for row in meetings.to_pylist()]
    assert order == sorted(order)


def test_a_slice_refuses_a_mart_that_also_reads_a_series_that_is_not_open(
    con, tmp_path, registry, monkeypatch
):
    monkeypatch.setattr("ofl.publish.UNRELEASED_MARTS", frozenset())
    _create_copom(con)
    mart = "mart_copom_option_prices"
    monkeypatch.setitem(MART_INPUTS, mart, ("b3_deriv_quotes", "cdi"))
    monkeypatch.setitem(SITE_SLICES, mart, SITE_SLICES[mart]._replace(open_inputs=("cdi",)))
    manifest = _publish(con, tmp_path, registry, run_id="r1")
    assert {"name": mart, "reason": "private"} in manifest["skipped"]
    assert list(tmp_path.rglob(f"{mart}*")) == []


@pytest.mark.parametrize("removed", ["b3_deriv_quotes", "over"])
def test_a_slice_with_an_unknown_input_is_skipped_and_the_rest_is_published(
    con, tmp_path, registry, monkeypatch, removed
):
    monkeypatch.setattr("ofl.publish.UNRELEASED_MARTS", frozenset())
    _create_copom(con)
    # The registry is loaded once for every test, so what is taken out has to come back.
    monkeypatch.delitem(registry.series, removed)
    manifest = _publish(con, tmp_path, registry, run_id="r1")
    assert {"name": "mart_copom_meeting_daily", "reason": "missing"} in manifest["skipped"]
    assert list(tmp_path.rglob("mart_copom_meeting_daily*")) == []
    assert manifest["marts"]
