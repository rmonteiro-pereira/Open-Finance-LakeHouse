"""The two marts of the DI1 and DAP curves, built by the gold run from invented contracts and rates."""

import re
from datetime import date

import duckdb
import polars as pl
import pytest
from deltalake import DeltaTable

from ofl.business_calendar import business_days_between
from ofl.interest_rate_curve import FIXED_TERMS_IN_YEARS
from ofl.platform import metrics
from ofl.rate_futures_curve import RateFuturesTables, rate_futures_tables
from ofl.transform.gold import computed_tables, runner
from ofl.transform.gold.runner import _check_sql

TERMS = "mart_rate_futures_curve_terms"
CONTRACTS = "mart_rate_futures_daily"
SOURCE_CHECK = "assert_rate_futures_are_b3_settlements"
TERMS_CHECK = "assert_rate_futures_curve_terms_are_bracketed"
KEY_CHECK = "assert_rate_futures_daily_has_one_row_per_contract_and_day"

DAY = date(2026, 3, 2)
DAY_WITHOUT_DAP = date(2026, 3, 3)
DAY_WITH_ONE_LONG_CONTRACT = date(2026, 3, 5)
BEFORE_THE_LAW = date(2022, 3, 2)

CONTRACTS_OF_THE_DAY = [
    # DI1H26 expires on the trade date, and DI1J26 has exactly the minimum term of 30 days.
    (DAY, "DI1H26", 16.0, 50_000),
    (DAY, "DI1J26", 15.0, 10_000),
    (DAY, "DI1F27", 14.0, 10_000),
    (DAY, "DI1N27", 13.8, 9_999),
    (DAY, "DI1F28", 13.6, 9_999),
    (DAY, "DI1G28", 13.5, 50_000),
    (DAY, "DI1F31", 13.0, 20_000),
    (DAY, "DI1F37", 13.4, 20_000),
    (DAY, "DAPK26", 9.0, 50_000),
    (DAY, "DAPK27", 8.0, 1_000),
    (DAY, "DAPQ30", 7.5, 999),
    # The nominal curve ends before this contract does.
    (DAY, "DAPQ40", 7.0, 1_000),
]
SETTLEMENTS = [
    *CONTRACTS_OF_THE_DAY,
    # One day later the same contract is under the minimum term.
    (DAY_WITHOUT_DAP, "DI1J26", 15.0, 50_000),
    (DAY_WITHOUT_DAP, "DI1F27", 14.1, None),
    (DAY_WITHOUT_DAP, "DI1F37", 13.3, 20_000),
    (DAY_WITH_ONE_LONG_CONTRACT, "DI1J26", 15.0, 50_000),
    (DAY_WITH_ONE_LONG_CONTRACT, "DI1F37", 13.3, 20_000),
    (BEFORE_THE_LAW, "DI1F23", 12.0, 20_000),
    (BEFORE_THE_LAW, "DI1F29", 11.5, 20_000),
]
OTHER_SYMBOLS = [(DAY, "DOLZ27", 5000.0, 90_000), (DAY, "DI1F27F28", 99.0, 90_000), (DAY, "DI1F33", None, 0)]
# A real rate of -100% leaves nothing to divide by when the inflation is computed.
TOTAL_LOSS_DAY = date(2026, 3, 4)
TOTAL_LOSS = [(TOTAL_LOSS_DAY, "DI1F27", 14.0, 1), (TOTAL_LOSS_DAY, "DI1F37", 14.0, 1), (TOTAL_LOSS_DAY, "DAPK28", -100.0, 1)]

# One Tesouro bond, so that a run has other marts to build.
ONE_BOND = pl.DataFrame({"date": [DAY], "bond": ["Tesouro Prefixado"], "maturity": [date(2031, 1, 1)], "sell_rate": [14.0]}).with_columns(
    pl.lit("tesouro_direto").alias("source"),
    pl.lit(None, dtype=pl.Float64).alias("buy_rate"),
    pl.lit(None, dtype=pl.Float64).alias("sell_price"),
)
OTHER_MARTS = {"mart_yield_curve", *computed_tables.TREASURY_CURVE_MARTS}

# `_run_gold` replaces `duckdb.connect`, and a second run in the same test needs the real one.
_connect = duckdb.connect


def _run_gold(monkeypatch, settlements, *, write: bool = False) -> tuple[duckdb.DuckDBPyConnection, dict[str, int]]:
    """Run the whole gold build with only the storage and the silver tables replaced."""
    schema = {"date": pl.Date, "symbol": pl.String, "settlement_rate": pl.Float64, "contracts": pl.Float64}
    quotes = pl.DataFrame(settlements, schema=schema, orient="row").with_columns(pl.lit(None, dtype=pl.Float64).alias("ref_price"))
    connection = _connect()
    monkeypatch.setattr(duckdb, "connect", lambda: connection)
    monkeypatch.setattr(runner, "configure_minio", lambda con: None)
    silver = {"fact_derivatives_quote": quotes.to_arrow(), "fact_treasury": ONE_BOND.to_arrow()}
    monkeypatch.setattr(runner, "register_silver", lambda con: [con.register(name, rows) for name, rows in silver.items()])
    return connection, runner.run_gold(write=write)


@pytest.fixture(autouse=True)
def pushed(monkeypatch) -> dict[str, str]:
    """The metrics each mart sends, kept here instead of going to the network."""
    bodies = {}
    monkeypatch.setattr(metrics, "_push", lambda group, body: bodies.update({group: body}))
    return bodies


def _alerts(pushed: dict[str, str]) -> set[str]:
    """The marts whose last metric says that a check failed."""
    return {mart for mart, body in pushed.items() if re.search(r"^ofl_dq_failed\{.*\} 1$", body, re.MULTILINE)}


@pytest.fixture
def gold(monkeypatch):
    connection, _ = _run_gold(monkeypatch, [*SETTLEMENTS, *OTHER_SYMBOLS])
    return connection


def _terms(con, day: date) -> dict[int, tuple]:
    query = f"SELECT term_years, term_date, nominal_rate, real_rate, implied_inflation FROM {TERMS} WHERE trade_date = ?"
    return {years: tuple(values) for years, *values in con.execute(query, [day]).fetchall()}


def _contracts(con, column: str, day: date = DAY) -> dict[str, object]:
    query = f"SELECT symbol, {column} FROM {CONTRACTS} WHERE trade_date = ? AND {column} IS NOT NULL"
    return dict(con.execute(query, [day]).fetchall())


def _flat_forward(short: tuple[date, float], long: tuple[date, float], days: int, trade_date: date = DAY) -> float:
    """The rate at ``days`` by discount factors, written apart from the module under test."""
    short_days, long_days = (business_days_between(trade_date, expiry, known_on=trade_date) for expiry in (short[0], long[0]))
    weight = (days - short_days) / (long_days - short_days)
    short_factor = (1 + short[1] / 100) ** (-short_days / 252)
    long_factor = (1 + long[1] / 100) ** (-long_days / 252)
    return ((short_factor ** (1 - weight) * long_factor**weight) ** (-252 / days) - 1) * 100


def test_fixed_terms_use_every_contract_with_the_minimum_term_liquid_or_not(gold):
    terms = _terms(gold, DAY)
    assert terms[1][1] == pytest.approx(_flat_forward((date(2027, 1, 4), 14.0), (date(2027, 7, 1), 13.8), 252), abs=1e-9)
    nominal = _flat_forward((date(2028, 2, 1), 13.5), (date(2031, 1, 2), 13.0), 3 * 252)
    # 15 May 2027 is a Saturday, so that DAP expires on the 17th.
    real = _flat_forward((date(2027, 5, 17), 8.0), (date(2030, 8, 15), 7.5), 3 * 252)
    assert terms[3][1:3] == (pytest.approx(nominal, abs=1e-9), pytest.approx(real, abs=1e-9))
    assert terms[3][3] == pytest.approx(((1 + nominal / 100) / (1 + real / 100) - 1) * 100, abs=1e-9)
    # The DAP of May 2026 is too short for the real curve, which starts after one year.
    assert terms[1][2:] == (None, None)


def test_a_day_without_dap_keeps_the_nominal_curve(gold):
    terms = _terms(gold, DAY_WITHOUT_DAP)
    assert sorted(terms) == list(FIXED_TERMS_IN_YEARS)
    assert all(nominal is not None for _, nominal, *_ in terms.values())
    assert {values[2:] for values in terms.values()} == {(None, None)}


def test_a_contract_under_the_minimum_term_gives_no_rate_at_a_term(gold):
    assert {values[1:] for values in _terms(gold, DAY_WITH_ONE_LONG_CONTRACT).values()} == {(None, None, None)}
    assert gold.execute(_check_sql(TERMS_CHECK)).fetchall() == []


def test_old_days_use_the_calendar_of_their_time_and_never_extrapolate(gold):
    # 20 November falls on a weekday in 2024, 2025, 2026 and 2028, but it was not a holiday yet.
    days = _contracts(gold, "business_days", BEFORE_THE_LAW)["DI1F29"]
    assert days == business_days_between(BEFORE_THE_LAW, date(2029, 1, 2), known_on=DAY) + 4
    terms = _terms(gold, BEFORE_THE_LAW)
    five_years = _flat_forward((date(2023, 1, 2), 12.0), (date(2029, 1, 2), 11.5), 5 * 252, BEFORE_THE_LAW)
    assert terms[5][:2] == (date(2027, 3, 8), pytest.approx(five_years, abs=1e-9))
    assert [years for years, values in terms.items() if values[1] is None] == [7, 10]


def test_every_contract_keeps_a_row_and_only_the_liquid_ones_are_drawn(gold):
    assert _contracts(gold, "rate") == {symbol: rate for _, symbol, rate, _ in CONTRACTS_OF_THE_DAY}
    assert _contracts(gold, "expiry")["DI1H26"] == DAY
    assert _contracts(gold, "business_days")["DI1H26"] == 0
    drawn = _contracts(gold, "drawn_on_curve")
    assert {symbol for symbol, curve in drawn.items() if curve == "nominal"} == {"DI1J26", "DI1F27", "DI1F31", "DI1F37"}
    assert {symbol for symbol, curve in drawn.items() if curve == "real"} == {"DAPK27", "DAPQ40"}
    assert _contracts(gold, "drawn_on_curve", DAY_WITHOUT_DAP) == {"DI1F37": "nominal"}


def test_a_contract_without_a_traded_quantity_did_not_trade(gold):
    assert _contracts(gold, "contracts_traded", DAY_WITHOUT_DAP) == {"DI1J26": 50_000, "DI1F27": 0, "DI1F37": 20_000}


def test_implied_inflation_is_on_every_dap_the_nominal_curve_reaches(gold):
    implied = _contracts(gold, "implied_inflation")
    assert set(implied) == {"DAPK27", "DAPQ30"}
    days = business_days_between(DAY, date(2030, 8, 15), known_on=DAY)
    nominal = _flat_forward((date(2028, 2, 1), 13.5), (date(2031, 1, 2), 13.0), days)
    assert implied["DAPQ30"] == pytest.approx(((1 + nominal / 100) / 1.075 - 1) * 100, abs=1e-9)


def test_forward_rates_link_the_liquid_january_contracts(gold):
    forwards = _contracts(gold, "forward_rate")
    assert set(forwards) == {"DI1F27", "DI1F31", "DI1F37"}
    assert forwards["DI1F27"] == _contracts(gold, "rate")["DI1F27"]
    days = _contracts(gold, "business_days")
    growth = 1.13 ** (days["DI1F31"] / 252) / 1.14 ** (days["DI1F27"] / 252)
    assert forwards["DI1F31"] == pytest.approx((growth ** (252 / (days["DI1F31"] - days["DI1F27"])) - 1) * 100, abs=1e-9)


@pytest.mark.parametrize(
    ("tampered", "reason"),
    [
        (f"SELECT * REPLACE (COALESCE(real_rate, 8.0) AS real_rate) FROM {TERMS}", "extrapolated"),
        (f"SELECT * REPLACE (NULL::DOUBLE AS nominal_rate) FROM {TERMS}", "missing_rate"),
        (f"SELECT * REPLACE (nominal_rate + 5 AS nominal_rate) FROM {TERMS}", "rate_outside_its_neighbours"),
        (f"SELECT * REPLACE (real_rate - 5 AS real_rate) FROM {TERMS}", "rate_outside_its_neighbours"),
        (f"SELECT * REPLACE (NULL::DOUBLE AS implied_inflation) FROM {TERMS}", "implied_inflation_without_both_rates"),
        (f"SELECT * FROM {TERMS} UNION ALL SELECT * FROM {TERMS}", "repeated_term"),
        (f"SELECT * FROM {TERMS} WHERE term_years <> 7", "missing_term"),
    ],
)
def test_the_terms_check_finds_each_mistake(gold, tampered, reason):
    assert gold.execute(_check_sql(TERMS_CHECK)).fetchall() == []
    gold.register(TERMS, gold.execute(tampered).to_arrow_table())
    assert reason in {row[-1] for row in gold.execute(_check_sql(TERMS_CHECK)).fetchall()}


def test_a_repeated_contract_fails_the_key_check(gold):
    assert gold.execute(_check_sql(KEY_CHECK)).fetchall() == []
    gold.register(CONTRACTS, gold.execute(f"SELECT * FROM {CONTRACTS} UNION ALL SELECT * FROM {CONTRACTS}").to_arrow_table())
    assert len(gold.execute(_check_sql(KEY_CHECK)).fetchall()) == len(SETTLEMENTS)


def _change_one_rate(tables: RateFuturesTables) -> RateFuturesTables:
    changed = pl.when(pl.col("symbol") == "DI1F31").then(40.0).otherwise("rate").alias("rate")
    return tables._replace(contract_days=tables.contract_days.with_columns(changed))


def _lose_one_day(tables: RateFuturesTables) -> RateFuturesTables:
    other_days = pl.col("trade_date") != DAY
    return RateFuturesTables(tables.contract_days.filter(other_days), tables.term_days.filter(other_days))


def _lose_one_term(tables: RateFuturesTables) -> RateFuturesTables:
    return tables._replace(term_days=tables.term_days.slice(1))


def _keep(tables: RateFuturesTables) -> RateFuturesTables:
    return tables


ONLY_DAP = [row for row in SETTLEMENTS if row[1].startswith("DAP")]


@pytest.mark.parametrize(
    ("settlements", "tamper", "withheld", "reasons"),
    [
        ([], _keep, {TERMS, CONTRACTS}, {"no_settlements"}),
        (ONLY_DAP, _keep, {TERMS, CONTRACTS}, {"no_settlements"}),
        (SETTLEMENTS, _change_one_rate, {TERMS, CONTRACTS}, {"not_a_b3_settlement", "settlement_left_out"}),
        (SETTLEMENTS, _lose_one_day, {TERMS, CONTRACTS}, {"settlement_left_out"}),
        (SETTLEMENTS, _lose_one_term, {TERMS}, {"missing_term"}),
        ([*SETTLEMENTS, SETTLEMENTS[0]], _keep, {CONTRACTS}, {"repeated_contract"}),
    ],
    ids=["no quotes", "no DI1", "one changed rate", "one lost day", "one lost term", "one repeated contract"],
)
def test_a_failed_check_keeps_the_stored_version_and_raises_the_alert(
    monkeypatch, tmp_path, pushed, *, settlements, tamper, withheld, reasons
):
    monkeypatch.setattr(runner, "gold_uri", lambda name: str(tmp_path / name))
    monkeypatch.setattr(runner, "delta_storage_options", dict)
    _run_gold(monkeypatch, SETTLEMENTS, write=True)

    found = set()

    def keep_reasons(event, **fields):
        for row in fields.get("sample", []):
            # Rows of the key check have no reason of their own.
            found.add(row.get("failure_reason", "repeated_contract"))

    monkeypatch.setattr(runner.log, "error", keep_reasons)
    monkeypatch.setattr(computed_tables, "rate_futures_tables", lambda quotes: tamper(rate_futures_tables(quotes)))
    _, built = _run_gold(monkeypatch, settlements, write=True)

    assert set(built) == (OTHER_MARTS | {TERMS, CONTRACTS}) - withheld
    assert found == reasons
    assert _alerts(pushed) == withheld
    assert {DeltaTable(str(tmp_path / mart)).version() for mart in withheld} == {0}


def _build_from(monkeypatch, silver: pl.DataFrame | None) -> tuple[set[str], list[str]]:
    """The marts built and the events logged when ``fact_derivatives_quote`` is ``silver``, or is absent."""
    events = []
    monkeypatch.setattr(computed_tables.log, "warning", lambda event, **fields: events.append(event))
    monkeypatch.setattr(computed_tables.log, "error", lambda event, **fields: events.append(event))
    connection = _connect()
    if silver is not None:
        connection.register("fact_derivatives_quote", silver.to_arrow())
    computed_tables.register_rate_futures_curves(connection)
    built = runner.execute_models(connection, write=False, models=[TERMS, CONTRACTS], skip_on_error=True)
    return set(built), events


def test_a_source_not_collected_yet_is_skipped_without_an_alert(monkeypatch, pushed):
    assert _build_from(monkeypatch, None) == (set(), ["rate_futures_curves_skipped"])
    assert _alerts(pushed) == set()


def test_a_source_that_lost_a_column_raises_the_alert(monkeypatch, pushed):
    without_rates = pl.DataFrame({"date": [DAY], "symbol": ["DI1F27"], "contracts": [1.0]})
    assert _build_from(monkeypatch, without_rates) == (set(), ["rate_futures_curves_failed"])
    assert _alerts(pushed) == {TERMS, CONTRACTS, *computed_tables.COPOM_EXPECTATION_MARTS}


def test_a_failed_calculation_leaves_out_only_the_marts_of_b3_futures(monkeypatch, pushed):
    errors = {}
    monkeypatch.setattr(computed_tables.log, "error", lambda event, **fields: errors.update({event: fields}))
    _, built = _run_gold(monkeypatch, [*SETTLEMENTS, *TOTAL_LOSS])
    assert set(built) == OTHER_MARTS
    assert set(errors) == {"rate_futures_curves_failed"}
    assert str(TOTAL_LOSS_DAY) in errors["rate_futures_curves_failed"]["error"]
    assert "ZeroDivisionError" in errors["rate_futures_curves_failed"]["traceback"]
    assert _alerts(pushed) == {TERMS, CONTRACTS, *computed_tables.COPOM_EXPECTATION_MARTS}
    assert all('check="rate_futures_curves_can_be_computed"' in pushed[mart] for mart in (TERMS, CONTRACTS))
