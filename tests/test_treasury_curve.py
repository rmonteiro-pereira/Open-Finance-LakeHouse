"""The two Tesouro curve marts, built by the gold run from invented bonds and rates."""

from datetime import date

import duckdb
import polars as pl
import pytest
from deltalake import DeltaTable

from ofl.business_calendar import business_days_between
from ofl.interest_rate_curve import FIXED_TERMS_IN_YEARS
from ofl.platform import metrics
from ofl.transform.gold import computed_tables, runner
from ofl.transform.gold.runner import _check_sql
from ofl.treasury_curve import TreasuryCurveTables, treasury_curve_tables

TERMS = "mart_treasury_curve_terms"
BONDS = "mart_treasury_bond_daily"
SOURCE_CHECK = "assert_treasury_bonds_are_tesouro_direto_quotes"
TERMS_CHECK = "assert_treasury_curve_terms_are_bracketed"
KEY_CHECK = "assert_treasury_bond_daily_has_one_row_per_bond_and_day"

FIXED = "Tesouro Prefixado"
FIXED_COUPON = "Tesouro Prefixado com Juros Semestrais"
REAL = "Tesouro IPCA+"
REAL_COUPON = "Tesouro IPCA+ com Juros Semestrais"

DAY = date(2026, 3, 2)
ONE_VERTEX_DAY = date(2026, 3, 3)
BEFORE_THE_LAW = date(2022, 3, 2)
BEFORE_THE_FIRST_DAY = date(2021, 9, 10)

BONDS_OF_THE_DAY = [
    (DAY, FIXED, date(2026, 3, 20), 15.0),
    (DAY, FIXED, date(2027, 1, 1), 13.0),
    (DAY, FIXED, date(2031, 1, 1), 14.0),
    (DAY, FIXED_COUPON, date(2031, 1, 1), 13.5),
    (DAY, FIXED_COUPON, date(2035, 1, 1), 14.2),
    (DAY, REAL, date(2028, 5, 15), 7.0),
    (DAY, REAL, date(2032, 8, 15), 7.4),
    (DAY, REAL_COUPON, date(2030, 8, 15), 7.1),
    (DAY, REAL_COUPON, date(2040, 8, 15), 7.3),
]
QUOTES = [
    *BONDS_OF_THE_DAY,
    (ONE_VERTEX_DAY, FIXED, date(2027, 1, 1), 13.1),
    (BEFORE_THE_LAW, FIXED, date(2023, 1, 1), 12.0),
    (BEFORE_THE_LAW, FIXED, date(2029, 1, 1), 11.5),
    (BEFORE_THE_FIRST_DAY, FIXED_COUPON, date(2031, 1, 1), 10.5),
]
# ANBIMA names a bond by its Selic code. The second row has the name and a maturity no other bond has.
ANBIMA_QUOTES = [
    (DAY, "100000", date(2031, 1, 1), 40.0),
    (DAY, FIXED, date(2029, 1, 1), 40.0),
]


# A real rate of -100% leaves nothing to divide by when the inflation is computed.
TOTAL_LOSS_DAY = date(2026, 3, 4)
TOTAL_LOSS_QUOTES = [
    (TOTAL_LOSS_DAY, FIXED, date(2027, 1, 1), 13.0),
    (TOTAL_LOSS_DAY, FIXED, date(2031, 1, 1), 14.0),
    (TOTAL_LOSS_DAY, REAL, date(2028, 5, 15), -100.0),
]


# `_run_gold` replaces `duckdb.connect`, and a second run in the same test needs the real one.
_connect = duckdb.connect


def _treasury_table(quotes, source: str) -> pl.DataFrame:
    columns = {"date": pl.Date, "bond": pl.String, "maturity": pl.Date, "sell_rate": pl.Float64}
    return pl.DataFrame(quotes, schema=columns, orient="row").with_columns(
        pl.lit(source).alias("source"),
        pl.lit(None, dtype=pl.Float64).alias("buy_rate"),
        pl.lit(None, dtype=pl.Float64).alias("sell_price"),
    )


def _run_gold(monkeypatch, quotes, *, write: bool = False) -> tuple[duckdb.DuckDBPyConnection, dict[str, int]]:
    """Run the whole gold build with only the storage and the silver tables replaced."""
    treasury = pl.concat([_treasury_table(quotes, "tesouro_direto"), _treasury_table(ANBIMA_QUOTES, "anbima")])
    connection = _connect()
    monkeypatch.setattr(duckdb, "connect", lambda: connection)
    monkeypatch.setattr(runner, "configure_minio", lambda con: None)
    monkeypatch.setattr(runner, "register_silver", lambda con: con.register("fact_treasury", treasury.to_arrow()))
    return connection, runner.run_gold(write=write)


@pytest.fixture
def gold(monkeypatch):
    connection, _ = _run_gold(monkeypatch, QUOTES)
    return connection


def _terms(con, day: date) -> dict[int, tuple]:
    query = f"SELECT term_years, term_date, nominal_rate, real_rate, implied_inflation FROM {TERMS} WHERE trade_date = ?"
    return {years: tuple(values) for years, *values in con.execute(query, [day]).fetchall()}


def _bonds(con, column: str, day: date = DAY) -> dict[str, object]:
    query = f"SELECT bond_key, {column} FROM {BONDS} WHERE trade_date = ? AND {column} IS NOT NULL"
    return dict(con.execute(query, [day]).fetchall())


def _flat_forward(short: tuple[int, float], long: tuple[int, float], days: int) -> float:
    """The rate at ``days`` by discount factors, written apart from the module under test."""
    short_factor = (1 + short[1] / 100) ** (-short[0] / 252)
    long_factor = (1 + long[1] / 100) ** (-long[0] / 252)
    weight = (days - short[0]) / (long[0] - short[0])
    factor = short_factor ** (1 - weight) * long_factor**weight
    return (factor ** (-252 / days) - 1) * 100


def test_fixed_terms_are_interpolated_between_bonds_without_coupons(gold):
    terms = _terms(gold, DAY)
    short_nominal = (business_days_between(DAY, date(2027, 1, 1), known_on=DAY), 13.0)
    long_nominal = (business_days_between(DAY, date(2031, 1, 1), known_on=DAY), 14.0)
    short_real = (business_days_between(DAY, date(2028, 5, 15), known_on=DAY), 7.0)
    long_real = (business_days_between(DAY, date(2032, 8, 15), known_on=DAY), 7.4)
    nominal = _flat_forward(short_nominal, long_nominal, 3 * 252)
    real = _flat_forward(short_real, long_real, 3 * 252)
    assert terms[3][1] == pytest.approx(nominal, abs=1e-9)
    assert terms[3][2] == pytest.approx(real, abs=1e-9)
    assert terms[3][3] == pytest.approx(((1 + nominal / 100) / (1 + real / 100) - 1) * 100, abs=1e-9)


def test_a_term_outside_the_curve_keeps_its_date_and_has_no_rate(gold):
    terms = _terms(gold, DAY)
    assert sorted(terms) == [1, 2, 3, 4, 5, 7, 10]
    # Bonds with coupons reach 2035 and 2040, but they give no rate at a fixed term.
    assert terms[10][1:] == (None, None, None)
    # Only the fixed-rate curve reaches two years, so there is no implied inflation.
    assert terms[2][1] is not None
    assert terms[2][2:] == (None, None)
    assert terms[10][0] == date(2036, 3, 26)


def test_a_day_with_one_vertex_has_no_rate_at_any_term(gold):
    terms = _terms(gold, ONE_VERTEX_DAY)
    assert len(terms) == len(FIXED_TERMS_IN_YEARS)
    assert {values[1:] for values in terms.values()} == {(None, None, None)}
    assert _bonds(gold, "forward_rate", ONE_VERTEX_DAY) == {"LTN:2027-01-01": 13.1}


def test_of_two_bonds_with_the_same_maturity_the_curve_takes_the_one_without_coupons(gold):
    curves = _bonds(gold, "drawn_on_curve")
    assert curves == {
        "LTN:2027-01-01": "nominal",
        "LTN:2031-01-01": "nominal",
        "NTN-F:2035-01-01": "nominal",
        "NTN-B Principal:2028-05-15": "real",
        "NTN-B Principal:2032-08-15": "real",
        "NTN-B:2040-08-15": "real",
    }
    # Both bonds keep a row and their own rate, so a history can stay on either of them.
    rates = _bonds(gold, "rate")
    assert (rates["LTN:2031-01-01"], rates["NTN-F:2031-01-01"]) == (14.0, 13.5)


def test_implied_inflation_compares_bonds_with_coupons_only_past_the_others(gold):
    implied = _bonds(gold, "implied_inflation")
    assert set(implied) == {"NTN-B Principal:2028-05-15", "LTN:2031-01-01", "NTN-F:2035-01-01"}
    short = (business_days_between(DAY, date(2030, 8, 15), known_on=DAY), 7.1)
    long = (business_days_between(DAY, date(2040, 8, 15), known_on=DAY), 7.3)
    real = _flat_forward(short, long, business_days_between(DAY, date(2035, 1, 1), known_on=DAY))
    assert implied["NTN-F:2035-01-01"] == pytest.approx((1.142 / (1 + real / 100) - 1) * 100, abs=1e-9)


def test_forward_rates_link_the_fixed_rate_bonds_without_coupons(gold):
    forwards = _bonds(gold, "forward_rate")
    assert set(forwards) == {"LTN:2027-01-01", "LTN:2031-01-01"}
    days = _bonds(gold, "business_days")
    short_growth = 1.13 ** (days["LTN:2027-01-01"] / 252)
    long_growth = 1.14 ** (days["LTN:2031-01-01"] / 252)
    period = days["LTN:2031-01-01"] - days["LTN:2027-01-01"]
    assert forwards["LTN:2027-01-01"] == _bonds(gold, "rate")["LTN:2027-01-01"]
    assert forwards["LTN:2031-01-01"] == pytest.approx(((long_growth / short_growth) ** (252 / period) - 1) * 100, abs=1e-9)


def test_business_days_before_the_law_leave_out_consciencia_negra(gold):
    days = _bonds(gold, "business_days", BEFORE_THE_LAW)["LTN:2029-01-01"]
    # 20 November falls on a weekday in 2024, 2025, 2026 and 2028.
    assert days == business_days_between(BEFORE_THE_LAW, date(2029, 1, 1), known_on=DAY) + 4
    assert _terms(gold, BEFORE_THE_LAW)[5][0] == date(2027, 3, 8)


def test_the_first_quote_is_older_than_the_first_row(gold):
    assert gold.execute(f"SELECT min(trade_date) FROM {BONDS}").fetchone() == (BEFORE_THE_LAW,)
    first_quotes = _bonds(gold, "first_quote_date")
    assert first_quotes["NTN-F:2031-01-01"] == BEFORE_THE_FIRST_DAY
    assert first_quotes["LTN:2031-01-01"] == DAY


def test_no_anbima_row_enters_the_marts(gold):
    with_anbima = gold.execute("SELECT count(*) FROM mart_yield_curve WHERE source = 'anbima'").fetchone()
    assert with_anbima == (len(ANBIMA_QUOTES),)
    assert set(_bonds(gold, "rate").values()) == {rate for *_, rate in BONDS_OF_THE_DAY}


def test_the_source_check_finds_a_changed_rate_and_the_quotes_left_out(gold):
    assert gold.execute(_check_sql(SOURCE_CHECK)).fetchall() == []
    one_changed = "SELECT * REPLACE (40.0 AS rate) FROM treasury_bond_day WHERE bond_key = 'LTN:2031-01-01'"
    gold.register("treasury_bond_day", gold.execute(one_changed).to_arrow_table())
    reasons = {row[-1] for row in gold.execute(_check_sql(SOURCE_CHECK)).fetchall()}
    assert reasons == {"not_a_tesouro_direto_quote", "quote_left_out"}


@pytest.mark.parametrize(
    ("tampered", "reason"),
    [
        ("SELECT * REPLACE (COALESCE(nominal_rate, 14.0) AS nominal_rate) FROM terms", "extrapolated"),
        ("SELECT * REPLACE (NULL::DOUBLE AS real_rate) FROM terms", "missing_rate"),
        ("SELECT * REPLACE (nominal_rate + 5 AS nominal_rate) FROM terms", "rate_outside_its_neighbours"),
        ("SELECT * REPLACE (nominal_rate - 5 AS nominal_rate) FROM terms", "rate_outside_its_neighbours"),
        ("SELECT * REPLACE (NULL::DOUBLE AS implied_inflation) FROM terms", "implied_inflation_without_both_rates"),
        ("SELECT * FROM terms UNION ALL SELECT * FROM terms", "repeated_term"),
    ],
)
def test_the_terms_check_finds_each_mistake(gold, tampered, reason):
    assert gold.execute(_check_sql(TERMS_CHECK)).fetchall() == []
    gold.register("terms", gold.execute(f"SELECT * FROM {TERMS}").to_arrow_table())
    gold.register(TERMS, gold.execute(tampered).to_arrow_table())
    assert reason in {row[-1] for row in gold.execute(_check_sql(TERMS_CHECK)).fetchall()}


def _without_one_term(tables: TreasuryCurveTables) -> TreasuryCurveTables:
    one_term = (pl.col("trade_date") == DAY) & (pl.col("term_years") == FIXED_TERMS_IN_YEARS[0])
    return tables._replace(term_days=tables.term_days.filter(~one_term))


def _without_the_terms_of_one_day(tables: TreasuryCurveTables) -> TreasuryCurveTables:
    return tables._replace(term_days=tables.term_days.filter(pl.col("trade_date") != DAY))


def _without_one_day(tables: TreasuryCurveTables) -> TreasuryCurveTables:
    other_days = pl.col("trade_date") != DAY
    return TreasuryCurveTables(tables.bond_days.filter(other_days), tables.term_days.filter(other_days))


@pytest.mark.parametrize(
    ("quotes", "lose_rows", "withheld", "reason"),
    [
        ([], lambda tables: tables, {TERMS, BONDS}, "no_quotes"),
        (QUOTES, _without_one_term, {TERMS}, "missing_term"),
        (QUOTES, _without_the_terms_of_one_day, {TERMS}, "missing_term"),
        (QUOTES, _without_one_day, {TERMS, BONDS}, "quote_left_out"),
    ],
    ids=["empty slice", "one term", "the terms of one day", "one day in both tables"],
)
def test_missing_rows_keep_the_stored_version(monkeypatch, tmp_path, *, quotes, lose_rows, withheld, reason):
    monkeypatch.setattr(runner, "gold_uri", lambda name: str(tmp_path / name))
    monkeypatch.setattr(runner, "delta_storage_options", dict)
    _run_gold(monkeypatch, QUOTES, write=True)
    good_rows = {mart: DeltaTable(str(tmp_path / mart)).to_pyarrow_table() for mart in withheld}

    failures = {}
    monkeypatch.setattr(runner.log, "error", lambda event, **fields: failures.setdefault(event, []).append(fields))
    monkeypatch.setattr(computed_tables, "treasury_curve_tables", lambda quotes: lose_rows(treasury_curve_tables(quotes)))
    _, built = _run_gold(monkeypatch, quotes, write=True)

    assert set(built) == {"mart_yield_curve", TERMS, BONDS} - withheld
    assert {failure["model"] for failure in failures["gold_check_failed"]} == withheld
    assert {row["failure_reason"] for failure in failures["gold_check_failed"] for row in failure["sample"]} == {reason}
    for mart, rows in good_rows.items():
        stored = DeltaTable(str(tmp_path / mart))
        assert stored.version() == 0
        assert stored.to_pyarrow_table().equals(rows)


def test_a_repeated_bond_fails_the_key_check(gold):
    assert gold.execute(_check_sql(KEY_CHECK)).fetchall() == []
    twice = gold.execute(f"SELECT * FROM {BONDS} UNION ALL SELECT * FROM {BONDS} WHERE trade_date = ?", [DAY]).to_arrow_table()
    gold.register(BONDS, twice)
    assert len(gold.execute(_check_sql(KEY_CHECK)).fetchall()) == len(BONDS_OF_THE_DAY)


def _raise_an_unexpected_error(quotes):
    raise TypeError("an unexpected mistake")


@pytest.mark.parametrize(
    ("calculation", "cause"),
    [(treasury_curve_tables, "ZeroDivisionError"), (_raise_an_unexpected_error, "TypeError")],
)
def test_a_failed_calculation_leaves_out_only_the_two_marts(monkeypatch, calculation, cause):
    pushed = {}
    errors = []
    monkeypatch.setattr(metrics, "_push", lambda group, body: pushed.update({group: body}))
    monkeypatch.setattr(computed_tables.log, "error", lambda event, **fields: errors.append((event, fields)))
    monkeypatch.setattr(computed_tables, "treasury_curve_tables", calculation)
    _, built = _run_gold(monkeypatch, [*QUOTES, *TOTAL_LOSS_QUOTES])
    assert set(built) == {"mart_yield_curve"}
    [(event, fields)] = errors
    assert event == "treasury_curves_failed"
    assert cause in fields["traceback"]
    assert set(pushed) == {TERMS, BONDS}
    assert all('ofl_dq_failed{cadence="on_build",check="treasury_curves_can_be_computed"' in body for body in pushed.values())


def test_a_failed_calculation_names_the_trade_date():
    quotes = _treasury_table(TOTAL_LOSS_QUOTES, "tesouro_direto")
    with pytest.raises(ValueError, match="2026-03-04") as failure:
        treasury_curve_tables(quotes)
    assert isinstance(failure.value.__cause__, ZeroDivisionError)


def test_anbima_rows_let_in_by_mistake_withhold_the_two_marts_and_not_the_others(monkeypatch):
    every_source = computed_tables.TESOURO_DIRETO_QUOTES.replace("source = 'tesouro_direto'", "true")
    monkeypatch.setattr(computed_tables, "TESOURO_DIRETO_QUOTES", every_source)
    _, built = _run_gold(monkeypatch, QUOTES)
    assert set(built) == {"mart_yield_curve"}
