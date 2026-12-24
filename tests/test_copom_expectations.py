"""The three marts of what the market expected of the Copom, built by the gold run from invented prices and rates."""

import re
from datetime import date

import duckdb
import polars as pl
import pytest
from deltalake import DeltaTable

from ofl.copom_calendar import load_copom_calendars
from ofl.copom_path import MAXIMUM_FIT_ERROR, SelicLevel, estimate_selic_path
from ofl.futures_contract import di_expiry
from ofl.interest_rate_curve import FuturesQuote
from ofl.platform import metrics
from ofl.transform.gold import computed_tables, runner
from ofl.transform.gold.computed_tables import COPOM_EXPECTATION_MARTS, RATE_FUTURES_MARTS
from ofl.transform.gold.runner import _check_sql

MEETINGS, PRICES, EVES = COPOM_EXPECTATION_MARTS
MEETINGS_CHECK = "assert_copom_meeting_daily_is_complete"
PRICES_CHECK = "assert_copom_option_prices_are_chances"
EVES_CHECK = "assert_copom_decision_eves_are_complete"
TARGET_CHECK = "assert_selic_target_follows_listed_decisions"

BEFORE_THE_FIRST_DAY = date(2025, 12, 18)
TWO_DAYS_BEFORE = date(2026, 6, 15)
EVE = date(2026, 6, 16)
MEETING_DAY = date(2026, 6, 17)
IN_FORCE = date(2026, 6, 18)
CALENDAR_ANNOUNCED = date(2026, 6, 23)
TRADE_DATES = [TWO_DAYS_BEFORE, EVE, MEETING_DAY, IN_FORCE, CALENDAR_ANNOUNCED]

DI_CONTRACTS = [("DI1U26", 11.8, 20_000), ("DI1F27", 11.6, 20_000), ("DI1F28", 11.2, 20_000)]
OPTIONS = [
    (TWO_DAYS_BEFORE, "CPMM26C099750", 60.0, 1),
    (EVE, "CPMM26C099750", 70.5, 4),
    (EVE, "CPMM26C100000", 31.0, None),
    (EVE, "CPMM26C100250", 0.0, 2),
    (MEETING_DAY, "CPMM26C099750", 95.0, 1),
    (IN_FORCE, "CPMQ26C100000", 88.0, 3),
    (CALENDAR_ANNOUNCED, "CPMQ26C100000", None, 7),
]
QUOTE_SCHEMA = {"date": pl.Date, "symbol": pl.String, "settlement_rate": pl.Float64, "ref_price": pl.Float64, "contracts": pl.Float64}
FUTURES_ROWS = [(day, symbol, rate, None, traded) for day in [BEFORE_THE_FIRST_DAY, *TRADE_DATES] for symbol, rate, traded in DI_CONTRACTS]
OPTION_ROWS = [(day, symbol, None, price, traded) for day, symbol, price, traded in OPTIONS]

SURVEYS = [
    (date(2026, 1, 16), date(2026, 1, 19), "R1/2026", 12.0),
    (date(2026, 3, 6), date(2026, 3, 9), "R2/2026", 12.0),
    (date(2026, 4, 17), date(2026, 4, 20), "R3/2026", 12.0),
    (date(2026, 5, 29), date(2026, 6, 1), "R4/2026", 12.0),
    (date(2026, 6, 5), date(2026, 6, 8), "R4/2026", 11.75),
    # Collected before the meeting and published on its day.
    (date(2026, 6, 12), MEETING_DAY, "R4/2026", 11.75),
]


def _observations(last_target_day: date = date(2026, 8, 5), last_effective_day: date = date(2026, 8, 5)) -> pl.DataFrame:
    """The target falls from 12.00 to 11.75 on 18 June, and the effective rate moves away from it by 0.05 that day."""
    days = pl.date_range(date(2025, 12, 1), date(2026, 8, 5), eager=True)
    targets = [("selic_meta", day, 12.0 if day < IN_FORCE else 11.75) for day in days if day <= last_target_day]
    effective = [("over", day, 11.9 if day < IN_FORCE else 11.6) for day in days if day <= last_effective_day]
    return pl.DataFrame([*targets, *effective], schema=["series_id", "date", "value"], orient="row")


def _silver(quotes=None, observations=None) -> dict[str, pl.DataFrame]:
    rows = [*FUTURES_ROWS, *OPTION_ROWS] if quotes is None else quotes
    return {
        "fact_derivatives_quote": pl.DataFrame(rows, schema=QUOTE_SCHEMA, orient="row"),
        "fact_observation": _observations() if observations is None else observations,
        "fact_copom_expectation": pl.DataFrame(SURVEYS, schema=["date", "published_date", "meeting", "median"], orient="row"),
    }


# `_run_gold` replaces `duckdb.connect`, and a second run in the same test needs the real one.
_connect = duckdb.connect


def _run_gold(monkeypatch, silver, *, write=False):
    """Run the whole gold build with only the storage and the silver tables replaced."""
    connection = _connect()
    monkeypatch.setattr(duckdb, "connect", lambda: connection)
    monkeypatch.setattr(runner, "configure_minio", lambda con: None)
    monkeypatch.setattr(runner, "register_silver", lambda con: [con.register(name, rows.to_arrow()) for name, rows in silver.items()])
    return connection, set(runner.run_gold(write=write))


@pytest.fixture(autouse=True)
def pushed(monkeypatch) -> dict[str, str]:
    """The metrics each mart sends, kept here instead of going to the network."""
    bodies = {}
    monkeypatch.setattr(metrics, "_push", lambda group, body: bodies.update({group: body}))
    return bodies


def _alerts(pushed) -> set[str]:
    """The marts of this file whose last metric says that a check failed."""
    failed = {mart for mart, body in pushed.items() if re.search(r"^ofl_dq_failed\{.*\} 1$", body, re.MULTILINE)}
    return failed & set(COPOM_EXPECTATION_MARTS)


@pytest.fixture
def gold(monkeypatch):
    connection, built = _run_gold(monkeypatch, _silver())
    assert set(COPOM_EXPECTATION_MARTS) <= built
    return connection


def _meeting(con, day, meeting, columns):
    return con.execute(f"SELECT {columns} FROM {MEETINGS} WHERE trade_date = ? AND meeting = ?", [day, meeting]).fetchone()


def test_the_marts_start_on_the_first_trade_date_with_every_meeting_ahead(gold):
    rows = gold.execute(f"SELECT trade_date, list(meeting) FROM {MEETINGS} GROUP BY ALL ORDER BY ALL").fetchall()
    next_year = [f"R{number}/2027" for number in range(1, 9)]
    until_the_meeting = [f"R{number}/2026" for number in range(4, 9)] + next_year
    assert rows == [(day, until_the_meeting if day < IN_FORCE else until_the_meeting[1:]) for day in TRADE_DATES]


@pytest.mark.parametrize(
    ("trade_date", "level"),
    [
        (MEETING_DAY, SelicLevel(12.0, 11.9)),
        # The new target is in force, and the effective rate of the day comes out only on the next one.
        (IN_FORCE, SelicLevel(11.75, 11.65)),
        (CALENDAR_ANNOUNCED, SelicLevel(11.75, 11.6)),
    ],
)
def test_the_estimate_uses_the_selic_known_on_the_trade_date(gold, trade_date, level):
    quotes = [FuturesQuote(symbol, di_expiry(symbol), rate, traded) for symbol, rate, traded in DI_CONTRACTS]
    path = estimate_selic_path(trade_date, quotes, load_copom_calendars(), level)
    stored = gold.execute(f"SELECT meeting, meeting_date, di_rate, di_missing FROM {MEETINGS} WHERE trade_date = ?", [trade_date]).fetchall()
    assert stored == [tuple(rate) for rate in path.rates]
    errors = gold.execute(f"SELECT DISTINCT largest_fit_error FROM {MEETINGS} WHERE trade_date = ?", [trade_date]).fetchall()
    assert errors == [(max(fit.error for fit in path.fits),)]


def test_chances_keep_the_published_prices_and_say_why_they_are_missing(gold):
    columns = "cut, keep, hike, total, contracts_traded, chance_missing"
    assert _meeting(gold, EVE, "R4/2026", columns) == (70.5, 31.0, 0.0, 101.5, 6, None)
    assert _meeting(gold, EVE, "R5/2026", columns) == (None, None, None, None, 0, "no_options")
    assert _meeting(gold, CALENDAR_ANNOUNCED, "R5/2026", columns) == (None, None, None, None, 7, "no_option_price")
    assert _meeting(gold, EVE, "R1/2027", "meeting_date, di_missing, chance_missing") == (None, "calendar_not_published", "calendar_not_published")
    assert _meeting(gold, CALENDAR_ANNOUNCED, "R1/2027", "meeting_date, di_missing, chance_missing") == (date(2027, 1, 27), None, "no_options")
    prices = gold.execute(f"SELECT meeting, change, price FROM {PRICES} WHERE trade_date = ?", [EVE]).fetchall()
    assert prices == [("R4/2026", -25, 70.5), ("R4/2026", 0, 31.0), ("R4/2026", 25, 0.0)]


def test_the_eve_points_to_the_last_day_and_survey_before_the_meeting(gold):
    eves = {row[0]: row[1:] for row in gold.execute(f"SELECT * FROM {EVES}").fetchall()}
    # Decisions are read from the target series, so the one of 5 August is not there yet.
    assert list(eves) == ["R1/2026", "R2/2026", "R3/2026", "R4/2026"]
    [estimate] = _meeting(gold, EVE, "R4/2026", "di_rate")
    assert eves["R4/2026"] == (EVE, date(2026, 6, 5), estimate, None, 70.5, None)
    assert eves["R1/2026"] == (None, date(2026, 1, 16), None, "no_trade_date_before", None, "no_trade_date_before")


def test_a_period_without_options_keeps_the_estimate(monkeypatch, pushed):
    connection, built = _run_gold(monkeypatch, _silver(FUTURES_ROWS))
    assert set(COPOM_EXPECTATION_MARTS) <= built
    assert _alerts(pushed) == set()
    reasons = connection.execute(f"SELECT DISTINCT chance_missing FROM {MEETINGS} WHERE meeting LIKE '%/2026'").fetchall()
    assert reasons == [("no_options",)]
    assert _meeting(connection, EVE, "R4/2026", "di_rate")[0] is not None


def test_a_day_with_a_poor_fit_has_no_rate_and_holds_nothing_back(monkeypatch, pushed):
    # Both contracts cover only the meeting of June, and no single rate explains the two.
    contradictory = [(EVE, "DI1N26", 11.8, None, 20_000.0), (EVE, "DI1Q26", 14.0, None, 20_000.0)]
    connection, built = _run_gold(monkeypatch, _silver([*FUTURES_ROWS, *OPTION_ROWS, *contradictory]))
    assert set(COPOM_EXPECTATION_MARTS) <= built
    assert _alerts(pushed) == set()
    error, *stored = _meeting(connection, EVE, "R4/2026", "largest_fit_error, di_rate, di_missing, total")
    assert error > MAXIMUM_FIT_ERROR
    assert stored == [None, "poor_fit", 101.5]
    assert _meeting(connection, TWO_DAYS_BEFORE, "R4/2026", "di_missing") == (None,)
    eve = connection.execute(f"SELECT di_rate, di_missing, chance FROM {EVES} WHERE meeting = 'R4/2026'").fetchone()
    assert eve == (None, "poor_fit", 70.5)


def test_without_focus_only_the_eves_are_left_out(monkeypatch, pushed):
    events = []
    monkeypatch.setattr(computed_tables.log, "warning", lambda event, **fields: events.append((event, fields.get("input"))))
    silver = _silver()
    del silver["fact_copom_expectation"]
    connection, built = _run_gold(monkeypatch, silver)
    assert set(COPOM_EXPECTATION_MARTS) - built == {EVES}
    assert ("copom_expectations_input_missing", "surveys") in events
    assert _alerts(pushed) == {EVES}
    assert _meeting(connection, EVE, "R4/2026", "di_missing, total") == (None, 101.5)


def test_an_effective_rate_of_five_business_days_ago_is_still_used(monkeypatch):
    _, built = _run_gold(monkeypatch, _silver(observations=_observations(last_effective_day=EVE)))
    assert set(COPOM_EXPECTATION_MARTS) <= built


def test_the_first_two_dates_of_a_decision_may_lack_its_target_and_keep_their_chances(monkeypatch, pushed):
    connection, built = _run_gold(monkeypatch, _silver(observations=_observations(MEETING_DAY)))
    assert set(COPOM_EXPECTATION_MARTS) <= built
    assert _alerts(pushed) == set()
    columns = "di_rate, di_missing, largest_fit_error, keep, contracts_traded"
    assert _meeting(connection, IN_FORCE, "R5/2026", columns) == (None, "target_not_published", None, 88.0, 3)
    assert _meeting(connection, CALENDAR_ANNOUNCED, "R5/2026", columns) == (None, "target_not_published", None, None, 7)
    assert _meeting(connection, MEETING_DAY, "R5/2026", "di_missing") == (None,)


@pytest.mark.parametrize(
    ("check", "mart", "tampered", "reason"),
    [
        (MEETINGS_CHECK, MEETINGS, "SELECT * FROM {mart} WHERE meeting <> 'R5/2026'", "missing_meeting"),
        (MEETINGS_CHECK, MEETINGS, "SELECT * FROM {mart} UNION ALL SELECT * FROM {mart}", "repeated_meeting"),
        (MEETINGS_CHECK, MEETINGS, "SELECT * REPLACE (coalesce(meeting_date, DATE '2027-01-27') AS meeting_date) FROM {mart}", "wrong_meeting_date"),
        (MEETINGS_CHECK, MEETINGS, "SELECT * REPLACE (NULL::DOUBLE AS di_rate) FROM {mart}", "rate_and_reason_disagree"),
        (MEETINGS_CHECK, MEETINGS, "SELECT * REPLACE ('no_usable_contract' AS di_missing) FROM {mart}", "rate_and_reason_disagree"),
        (MEETINGS_CHECK, MEETINGS, "SELECT * REPLACE (NULL::VARCHAR AS chance_missing) FROM {mart}", "chance_and_reason_disagree"),
        (MEETINGS_CHECK, MEETINGS, "SELECT * REPLACE (3.01 AS largest_fit_error) FROM {mart}", "rate_of_a_poor_fit"),
        (EVES_CHECK, "copom_meeting_day", "SELECT * REPLACE (3.01 AS largest_fit_error) FROM {mart}", "rate_of_a_poor_fit"),
        (MEETINGS_CHECK, "copom_option_price", "SELECT * REPLACE (-0.1 AS price) FROM {mart}", "price_is_not_a_chance"),
        (PRICES_CHECK, PRICES, "SELECT * FROM {mart} UNION ALL SELECT * FROM {mart}", "repeated_change"),
        (PRICES_CHECK, PRICES, "SELECT * REPLACE (price + 50 AS price) FROM {mart}", "price_is_not_a_chance"),
        (PRICES_CHECK, PRICES, "SELECT * REPLACE (price - 1 AS price) FROM {mart}", "price_is_not_a_chance"),
        (PRICES_CHECK, PRICES, "SELECT * FROM {mart} WHERE change <> 0", "prices_do_not_make_the_total"),
        (EVES_CHECK, EVES, "SELECT * FROM {mart} WHERE meeting <> 'R4/2026'", "missing_decision"),
        (EVES_CHECK, EVES, "SELECT * FROM {mart} UNION ALL SELECT * FROM {mart}", "repeated_decision"),
        (EVES_CHECK, EVES, "SELECT * REPLACE (DATE '2026-06-17' AS trade_date) FROM {mart}", "not_before_the_meeting"),
        (EVES_CHECK, EVES, "SELECT * REPLACE (DATE '2026-06-17' AS survey_date) FROM {mart}", "not_before_the_meeting"),
        (EVES_CHECK, EVES, "SELECT * REPLACE (NULL::DATE AS survey_date) FROM {mart}", "no_survey"),
        (EVES_CHECK, EVES, "SELECT * REPLACE (NULL::DOUBLE AS di_rate) FROM {mart}", "rate_and_reason_disagree"),
        (EVES_CHECK, EVES, "SELECT * REPLACE (NULL::DOUBLE AS chance) FROM {mart}", "chance_and_reason_disagree"),
        (EVES_CHECK, EVES, "SELECT * REPLACE (chance + 50 AS chance) FROM {mart}", "price_is_not_a_chance"),
    ],
)
def test_each_check_finds_each_mistake(gold, check, mart, tampered, reason):
    assert gold.execute(_check_sql(check)).fetchall() == []
    gold.register(mart, gold.execute(tampered.format(mart=mart)).to_arrow_table())
    assert reason in {row[-1] for row in gold.execute(_check_sql(check)).fetchall()}


def test_a_target_already_moved_on_a_holiday_is_not_an_unlisted_decision(gold):
    # As if 18 June were a holiday: the series moves on it, and the decision is in force from the 19th.
    late = "SELECT * REPLACE (CASE WHEN meeting = 'R4/2026' THEN DATE '2026-06-19' ELSE effective_date END AS effective_date) FROM dim_copom_meeting"
    gold.register("dim_copom_meeting", gold.execute(late).to_arrow_table())
    assert gold.execute(_check_sql(TARGET_CHECK)).fetchall() == []


# The target moves between two trade dates and no meeting is listed there.
EXTRAORDINARY_DECISION = _observations().with_columns(
    pl.when((pl.col("series_id") == "selic_meta") & (pl.col("date") >= date(2026, 6, 22))).then(12.5).otherwise("value").alias("value")
)
THIRD_DATE_IN_FORCE = [(date(2026, 6, 24), "DI1F27", 11.6, None, 20_000.0)]
HOLE_IN_THE_TARGET = _observations().filter(~((pl.col("series_id") == "selic_meta") & (pl.col("date") == date(2026, 4, 30))))
# Two trade dates need the missing target here: the day itself and the next one, whose gap comes from it.
# That is as many as may wait for the target of the newest decision, so only the hole itself can be the reason to refuse.
FROM_THE_MEETING_DAY = [row for row in [*FUTURES_ROWS, *OPTION_ROWS] if row[0] >= MEETING_DAY]
OPTION_ABOVE_100 = [*FUTURES_ROWS, (EVE, "CPMM26C099750", None, 100.5, 1)]


@pytest.mark.parametrize(
    ("silver", "withheld"),
    [
        (_silver(OPTION_ABOVE_100), {MEETINGS, PRICES, EVES}),
        (_silver(OPTION_ROWS), {MEETINGS, PRICES, EVES}),
        (_silver(observations=EXTRAORDINARY_DECISION), {MEETINGS, EVES}),
        # The decision in force since 18 June is not in the target series on the third trade date.
        (_silver([*FUTURES_ROWS, *OPTION_ROWS, *THIRD_DATE_IN_FORCE], _observations(MEETING_DAY)), {MEETINGS, PRICES, EVES}),
        (_silver(FROM_THE_MEETING_DAY, HOLE_IN_THE_TARGET), {MEETINGS, PRICES, EVES}),
        # Six business days before 23 June.
        (_silver(observations=_observations(last_effective_day=TWO_DAYS_BEFORE)), {MEETINGS, PRICES, EVES}),
    ],
    ids=["price above 100", "no DI1", "extraordinary decision", "target missing for three dates", "hole in the target", "old effective rate"],
)
def test_a_failure_keeps_the_stored_version_and_raises_the_alert(monkeypatch, tmp_path, pushed, silver, withheld):
    monkeypatch.setattr(runner, "gold_uri", lambda name: str(tmp_path / name))
    monkeypatch.setattr(runner, "delta_storage_options", dict)
    _run_gold(monkeypatch, _silver(), write=True)

    _, built = _run_gold(monkeypatch, silver, write=True)
    assert set(COPOM_EXPECTATION_MARTS) - built == withheld
    assert _alerts(pushed) == withheld
    assert {DeltaTable(str(tmp_path / mart)).version() for mart in withheld} == {0}


def test_a_mistake_in_the_dap_contracts_does_not_reach_these_marts(monkeypatch, pushed):
    # A real rate of -100% leaves nothing to divide by when the implied inflation is computed.
    total_loss = [(EVE, "DAPK28", -100.0, None, 1.0), (EVE, "DI1F37", 11.0, None, 1.0)]
    _, built = _run_gold(monkeypatch, _silver([*FUTURES_ROWS, *OPTION_ROWS, *total_loss]))
    assert built & set(RATE_FUTURES_MARTS) == set()
    assert set(COPOM_EXPECTATION_MARTS) <= built
    assert _alerts(pushed) == set()
