"""Licence tiers of the bond marts: Tesouro flows may be published, BCB secondary trades may not."""

import json

import duckdb
import pytest

from ofl.attribution import ODBL
from ofl.publish import (
    MART_INPUTS,
    ROW_LAYOUTS,
    SITE_SLICES,
    LocalTarget,
    mart_tier,
    publish,
)
from ofl.registry import load_registry

FLOW_MART = "mart_treasury_flow_daily"
TRADE_MART = "mart_bond_secondary_daily"
BOND_DAY_MART = "mart_treasury_bond_daily"
DECISION_MART = "mart_copom_decisions"
CURVE_TERM_MART = "mart_treasury_curve_terms"


@pytest.fixture
def registry():
    return load_registry("sources/registry.yml")


@pytest.fixture
def con():
    con = duckdb.connect()
    con.execute(
        f"CREATE TABLE {FLOW_MART} AS SELECT * FROM (VALUES "
        "(DATE '2026-12-15', 'LFT:2031-03-01', 10.0, 160000.0)) "
        "t(date, bond_key, sale_quantity, sale_value)"
    )
    con.execute(
        f"CREATE TABLE {TRADE_MART} AS SELECT * FROM (VALUES "
        "(DATE '2026-11-03', 'LFT:2027-03-01', 988474, 1.0)) t(date, bond_key, quantity, value)"
    )
    yield con
    con.close()


def _publish(con, tmp_path, registry):
    return publish(
        con,
        LocalTarget(tmp_path),
        registry=registry,
        relation=lambda _layer, table: table,
        run_id="r1",
    )


def test_tiers_follow_the_source_licences(registry):
    assert mart_tier(FLOW_MART, registry) == "open"
    assert mart_tier(TRADE_MART, registry) == "private"
    assert set(MART_INPUTS[FLOW_MART]) == {"tesouro_buybacks", "tesouro_sales"}


def test_the_private_bcb_trades_stay_out_of_the_snapshot(con, tmp_path, registry):
    manifest = _publish(con, tmp_path, registry)

    assert TRADE_MART not in {mart["name"] for mart in manifest["marts"]}
    assert {"name": TRADE_MART, "reason": "private"} in manifest["skipped"]
    written = [path.name for path in tmp_path.rglob("*") if path.is_file()]
    assert not any("bond_secondary" in name for name in written)
    assert "bacen_demab_trades" not in str([m["inputs"] for m in manifest["marts"]])


def test_the_tesouro_flows_are_published_with_their_licence_credit(con, tmp_path, registry):
    manifest = _publish(con, tmp_path, registry)

    flow = next(mart for mart in manifest["marts"] if mart["name"] == FLOW_MART)
    assert flow["download"] is True
    assert (tmp_path / flow["path"]).exists()
    assert flow["attribution"]["tesouro_sales"]["license"] == ODBL
    assert flow["attribution"]["tesouro_buybacks"]["license"] == ODBL


def test_the_bcb_series_is_credited_without_a_licence_in_the_catalogue(con, tmp_path, registry):
    manifest = _publish(con, tmp_path, registry)

    catalogue = json.loads((tmp_path / manifest["catalog"]).read_text(encoding="utf-8"))
    entry = next(s for s in catalogue["series"] if s["key"] == "bacen_demab_trades")
    assert entry["redistribution"] == "private"
    assert entry["attribution"]["license"] is None
    assert "pending" in entry["attribution"]["condition"]


def test_no_published_mart_or_site_slice_reads_the_bcb_trades(registry):
    pending = (
        "the BCB Demab licence is still to be checked: decide it before publishing these trades"
    )
    for mart in MART_INPUTS:
        if mart_tier(mart, registry) == "private":
            continue
        for key in MART_INPUTS[mart]:
            assert registry.series[key].handler != "bacen_demab", f"{mart} reads {key}; {pending}"
    for mart, site_slice in SITE_SLICES.items():
        assert registry.series[site_slice.source].handler != "bacen_demab", (
            f"{mart} slice: {pending}"
        )


def test_only_tesouro_curve_columns_and_rows_are_released(con, tmp_path, registry):
    con.execute("""
        CREATE TABLE mart_yield_curve AS SELECT
            DATE '2026-12-15' AS date, 'Tesouro Prefixado' AS bond,
            DATE '2028-01-01' AS maturity, 1.04 AS years_to_maturity,
            13.5 AS yield, 13.4 AS buy_rate, 875.0 AS sell_price,
            'prefixado' AS bond_type, 'LTN:2028-01-01' AS bond_key,
            'tesouro_direto' AS source, 999 AS internal_column
    """)
    # A metadata-only sentinel proves the source filter without copying sandbox market data.
    con.execute(
        "INSERT INTO mart_yield_curve SELECT date, bond, maturity, years_to_maturity, yield, buy_rate, sell_price, bond_type, bond_key, 'excluded_source', internal_column FROM mart_yield_curve"
    )
    manifest = _publish(con, tmp_path, registry)
    entry = next(mart for mart in manifest["marts"] if mart["name"] == "mart_yield_curve")
    assert mart_tier("mart_yield_curve", registry) == "private"
    assert entry["inputs"] == ["tesouro_direto"]
    assert entry["redistribution"] == "derived"
    assert entry["download"] is False
    assert entry["attribution"]["tesouro_direto"]["license"] == ODBL
    rows = con.execute("SELECT * FROM read_parquet(?)", [str(tmp_path / entry["path"])]).pl()
    assert rows.columns == list(SITE_SLICES["mart_yield_curve"].columns)
    assert rows.height == 1
    assert set(rows["source"]) == {"tesouro_direto"}


def test_treasury_layout_sorts_rows_and_bounds_each_bond_to_two_groups(con, tmp_path, registry):
    con.execute("""
        CREATE TABLE mart_yield_curve AS SELECT
            DATE '2004-01-01' + (row_number % 6144)::INTEGER AS date,
            'Tesouro Prefixado' AS bond,
            DATE '2030-01-01' AS maturity,
            1.0 AS years_to_maturity,
            13.5 AS yield, 13.4 AS buy_rate, 875.0 AS sell_price,
            'prefixado' AS bond_type,
            'LTN:' || (2030 + row_number // 6144)::VARCHAR || '-01-01' AS bond_key,
            'tesouro_direto' AS source
        FROM range(24576) rows(row_number)
        ORDER BY date DESC, bond_key DESC
    """)
    con.execute(f"""
        CREATE OR REPLACE TABLE {FLOW_MART} AS
        SELECT date, bond_key, 10.0 AS sale_quantity, 100.0 AS sale_value
        FROM mart_yield_curve ORDER BY date DESC, bond_key DESC
    """)
    manifest = _publish(con, tmp_path, registry)
    for name in ["mart_yield_curve", FLOW_MART]:
        entry = next(mart for mart in manifest["marts"] if mart["name"] == name)
        path = str(tmp_path / entry["path"])
        rows = con.execute("SELECT bond_key, date FROM read_parquet(?)", [path]).fetchall()
        assert rows == sorted(rows)
        metadata = con.execute(
            "SELECT row_group_id, row_group_num_rows, path_in_schema, stats_min, stats_max "
            "FROM parquet_metadata(?) WHERE path_in_schema IN ('bond_key', 'date') "
            "ORDER BY row_group_id, path_in_schema",
            [path],
        ).fetchall()
        assert len(metadata) == 6
        bond_groups = {}
        for group, count, column, low, high in metadata:
            assert count == 8192
            position = 0 if column == "bond_key" else 1
            values = [row[position] for row in rows[group * 8192 : (group + 1) * 8192]]
            assert low == str(min(values))
            assert high == str(max(values))
            if column == "bond_key":
                for key in set(values):
                    bond_groups.setdefault(key, []).append(group)
        assert max(map(len, bond_groups.values())) <= 2


def test_non_treasury_parquet_is_byte_identical_to_the_previous_writer(
    con, tmp_path, registry, monkeypatch
):
    import ofl.publish as publisher

    con.execute(
        "CREATE TABLE mart_fx AS SELECT DATE '2026-12-15' AS date, 'usd_brl' AS series_id, 5.5 AS rate"
    )
    current = _publish(con, tmp_path / "current", registry)
    original_write = publisher._write_parquet

    def previous_layout(connection, select, path, credits):
        previous_path = path.with_name("previous_" + path.name)
        result = original_write(connection, select, previous_path, credits)
        previous_path.rename(path)
        return result

    monkeypatch.setattr(publisher, "_write_parquet", previous_layout)
    previous = _publish(con, tmp_path / "previous", registry)
    unchanged = [entry for entry in current["marts"] if entry["name"] not in ROW_LAYOUTS]
    assert any(entry["name"] == "mart_fx" for entry in unchanged)
    for entry in unchanged:
        before = next(item for item in previous["marts"] if item["name"] == entry["name"])
        assert entry == before
        assert (tmp_path / "current" / entry["path"]).read_bytes() == (
            tmp_path / "previous" / before["path"]
        ).read_bytes()


def _entry(manifest, name):
    return next(mart for mart in manifest["marts"] if mart["name"] == name)


def _create_bond_days(con, days=2, bonds=2):
    """Bond days in the opposite of the published order, so that a test sees the sort."""
    con.execute(f"""
        CREATE OR REPLACE TABLE {BOND_DAY_MART} AS SELECT
            DATE '2021-09-13' + day::INTEGER AS trade_date,
            'LTN:' || (2028 + bond)::VARCHAR || '-01-01' AS bond_key,
            (1000 + bond)::INTEGER AS business_days,
            DATE '2004-12-31' AS first_quote_date
        FROM range({days}) days(day), range({bonds}) bonds(bond)
        ORDER BY day DESC, bond DESC
    """)


def _create_decisions(con):
    con.execute(f"""
        CREATE OR REPLACE TABLE {DECISION_MART} AS SELECT * FROM (VALUES
            (DATE '2026-12-09', DATE '2026-12-10', 13.75, 13.75, DATE '2026-09-17'),
            (DATE '2026-09-16', DATE '2026-09-17', 13.75, 14.0, DATE '2026-09-17')
        ) t(meeting_date, effective_date, selic_target, previous_target, in_force_since)
    """)


def test_the_bond_days_and_the_decisions_are_open_files_with_their_credit(con, tmp_path, registry):
    _create_bond_days(con)
    _create_decisions(con)
    manifest = _publish(con, tmp_path, registry)

    for name, source in ((BOND_DAY_MART, "tesouro_direto"), (DECISION_MART, "selic_meta")):
        entry = _entry(manifest, name)
        assert entry["redistribution"] == "open"
        assert entry["download"] is True
        assert entry["inputs"] == [source]
        assert list(entry["attribution"]) == [source]
        assert (tmp_path / entry["path"]).exists()
    assert _entry(manifest, BOND_DAY_MART)["attribution"]["tesouro_direto"]["license"] == ODBL
    assert _entry(manifest, BOND_DAY_MART)["max_date"] == "2021-09-14"
    assert _entry(manifest, DECISION_MART)["max_date"] == "2026-12-09"


def _create_curve_terms(con, days=2):
    con.execute(f"""
        CREATE OR REPLACE TABLE {CURVE_TERM_MART} AS SELECT
            DATE '2021-09-13' + day::INTEGER AS trade_date, years::INTEGER AS term_years,
            DATE '2030-01-01' AS term_date, 10.5 AS nominal_rate, 5.5 AS real_rate,
            4.7 AS implied_inflation
        FROM range({days}) days(day), (VALUES (1), (2), (3), (4), (5), (7), (10)) terms(years)
        ORDER BY day DESC, years DESC
    """)


def test_the_curve_terms_are_an_open_file_in_the_order_of_their_days(con, tmp_path, registry):
    _create_curve_terms(con, days=1200)
    entry = _entry(_publish(con, tmp_path, registry), CURVE_TERM_MART)

    assert (entry["redistribution"], entry["download"]) == ("open", True)
    assert entry["inputs"] == ["tesouro_direto"]
    assert entry["attribution"]["tesouro_direto"]["license"] == ODBL
    path = str(tmp_path / entry["path"])
    rows = con.execute("SELECT trade_date, term_years FROM read_parquet(?)", [path]).fetchall()
    assert rows == sorted(rows)
    assert len(rows) == 1200 * 7


def test_no_anbima_or_b3_series_feeds_the_released_marts(registry):
    for name in (BOND_DAY_MART, DECISION_MART, CURVE_TERM_MART):
        handlers = {registry.series[key].handler for key in MART_INPUTS[name]}
        assert not any("anbima" in handler or "b3" in handler for handler in handlers)
        assert name not in SITE_SLICES


def test_the_bonds_of_one_day_sit_together_and_in_few_groups(con, tmp_path, registry):
    _create_bond_days(con, days=300, bonds=60)
    _create_decisions(con)
    manifest = _publish(con, tmp_path, registry)

    path = str(tmp_path / _entry(manifest, BOND_DAY_MART)["path"])
    rows = con.execute("SELECT trade_date, bond_key FROM read_parquet(?)", [path]).fetchall()
    assert rows == sorted(rows)
    groups = con.execute(
        "SELECT stats_min, stats_max FROM parquet_metadata(?) "
        "WHERE path_in_schema = 'trade_date' ORDER BY row_group_id",
        [path],
    ).fetchall()
    assert len(groups) == 3
    for day in {str(row[0]) for row in rows}:
        assert sum(low <= day <= high for low, high in groups) <= 2
    decisions = str(tmp_path / _entry(manifest, DECISION_MART)["path"])
    meetings = con.execute("SELECT meeting_date FROM read_parquet(?)", [decisions]).fetchall()
    assert meetings == sorted(meetings)


def test_a_lakehouse_without_the_new_marts_still_publishes_the_others(con, tmp_path, registry):
    manifest = _publish(con, tmp_path, registry)

    reasons = {item["name"]: item["reason"] for item in manifest["skipped"]}
    assert reasons[BOND_DAY_MART] == "missing"
    assert reasons[DECISION_MART] == "missing"
    assert _entry(manifest, FLOW_MART)["download"] is True


def test_releasing_the_new_marts_changes_no_other_file(con, tmp_path, registry):
    before = _publish(con, tmp_path / "before", registry)
    _create_bond_days(con)
    _create_decisions(con)
    _create_curve_terms(con)
    after = _publish(con, tmp_path / "after", registry)

    assert {mart["name"] for mart in after["marts"]} - {
        mart["name"] for mart in before["marts"]
    } == {
        BOND_DAY_MART,
        DECISION_MART,
        CURVE_TERM_MART,
    }
    for entry in before["marts"]:
        assert _entry(after, entry["name"]) == entry
        old_file = tmp_path / "before" / entry["path"]
        assert (tmp_path / "after" / entry["path"]).read_bytes() == old_file.read_bytes()


QUOTE_SLICE = "mart_yield_curve"
DAY_SLICE = "mart_yield_curve_by_day"


def _create_quotes(con, days=300, bonds=60):
    """Quotes of two sources in no useful order. Only the rows of Tesouro Direto may leave."""
    con.execute(f"""
        CREATE OR REPLACE TABLE {QUOTE_SLICE} AS SELECT
            DATE '2021-09-13' + day::INTEGER AS date,
            'Tesouro Prefixado' AS bond,
            make_date(2028 + bond::INTEGER, 1, 1) AS maturity,
            2.5 AS years_to_maturity,
            10 + bond / 100 AS yield, 10.1 AS buy_rate, 800.0 + day AS sell_price,
            'prefixado' AS bond_type,
            'LTN:' || (2028 + bond)::VARCHAR || '-01-01' AS bond_key,
            source,
            1 AS internal_column
        FROM range({days}) days(day), range({bonds}) bonds(bond),
            (VALUES ('tesouro_direto'), ('anbima')) sources(source)
        ORDER BY day DESC, bond DESC
    """)


def test_the_day_slice_has_the_rows_of_the_quote_slice_by_day(con, tmp_path, registry):
    _create_quotes(con)
    manifest = _publish(con, tmp_path, registry)

    by_bond, by_day = _entry(manifest, QUOTE_SLICE), _entry(manifest, DAY_SLICE)
    described = ("redistribution", "download", "inputs", "attribution", "rows", "columns")
    assert [by_day[name] for name in described] == [by_bond[name] for name in described]
    assert (by_day["redistribution"], by_day["download"]) == ("derived", False)
    path = str(tmp_path / by_day["path"])
    rows = con.execute("SELECT * FROM read_parquet(?)", [path]).fetchall()
    other = con.execute("SELECT * FROM read_parquet(?)", [str(tmp_path / by_bond["path"])])
    assert sorted(rows) == sorted(other.fetchall())
    order = con.execute("SELECT date, bond_key FROM read_parquet(?)", [path]).fetchall()
    assert order == sorted(order)
    groups = con.execute(
        "SELECT stats_min, stats_max FROM parquet_metadata(?) WHERE path_in_schema = 'date'", [path]
    ).fetchall()
    assert len(groups) == 3
    for day in {str(row[0]) for row in order}:
        assert sum(low <= day <= high for low, high in groups) <= 2


def _old_copy(con, select, layout, credits, path):
    """The statement that wrote these files before the layouts had names."""
    text = json.dumps(credits, ensure_ascii=False).replace("'", "''")
    con.execute(
        f"COPY ({select}) TO '{path.as_posix()}' "
        f"(FORMAT PARQUET, COMPRESSION ZSTD, KV_METADATA {{attribution: '{text}'}}{layout})"
    )
    return path.read_bytes()


def test_the_files_published_before_keep_every_byte(con, tmp_path, registry):
    _create_quotes(con)
    con.execute(
        "CREATE TABLE mart_fx AS SELECT DATE '2026-12-15' AS date, 'usd_brl' AS series_id, 5.5 AS rate"
    )
    manifest = _publish(con, tmp_path, registry)

    columns = (
        "date, bond, maturity, years_to_maturity, yield, buy_rate, sell_price, bond_type, "
        "bond_key, source"
    )
    quotes = f"SELECT {columns} FROM {QUOTE_SLICE} WHERE source = 'tesouro_direto'"
    groups = ", ROW_GROUP_SIZE 8192"
    statements = {
        QUOTE_SLICE: (f"SELECT * FROM ({quotes}) ORDER BY bond_key, date", groups),
        FLOW_MART: (f"SELECT * FROM (SELECT * FROM {FLOW_MART}) ORDER BY bond_key, date", groups),
        "mart_fx": ("SELECT * FROM mart_fx", ""),
    }
    for name, (select, layout) in statements.items():
        entry = _entry(manifest, name)
        old = _old_copy(con, select, layout, entry["attribution"], tmp_path / f"{name}.parquet")
        assert (tmp_path / entry["path"]).read_bytes() == old, name
