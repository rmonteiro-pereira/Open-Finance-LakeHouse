"""What stays in bronze when a source answers without a day that is already stored.

Every table is a real local Delta table, read back after each collection. Every quote is invented.
"""

from datetime import UTC, date, datetime

import deltalake
import polars as pl
import pytest
from deltalake import DeltaTable
from structlog.testing import capture_logs

from ofl.ingestion import bacen_focus, landing, run_ingestion, yahoo
from ofl.ingestion.stored_days import DAY_RULES_BY_FACT, NEWEST_IN_THE_LOG, settle
from ofl.platform import metrics
from ofl.quality.contracts import ContractBreach
from ofl.registry import load_registry
from ofl.withdrawn_days import Withdrawal

ETF = "yahoo_etf"
# The registry lists one fund for this series. The rules count days per fund, so the tests give it three invented ones.
FUNDS = ["AAAA11.SA", "BBBB11.SA", "CCCC11.SA"]
THURSDAY, FRIDAY, MONDAY = date(2026, 12, 17), date(2026, 12, 18), date(2026, 12, 21)
ONE_DAY_OF_EVERY_FUND = len(FUNDS)


@pytest.fixture(autouse=True)
def pushed(monkeypatch):
    """What the gateway holds for a group: the last value and labels of each metric name, as a POST replaces them."""
    groups = {}

    def push(group, body):
        for line in body.splitlines():
            series, value = line.rsplit(" ", 1)
            groups.setdefault(group, {})[series.split("{")[0]] = (series, float(value))

    monkeypatch.setattr(metrics, "_push", push)
    return groups


@pytest.fixture(autouse=True)
def bronze(monkeypatch, tmp_path):
    """Keep the Delta tables local; gives a reader of what is stored for a series, None when it has no table."""
    monkeypatch.setattr(landing, "bronze_uri", lambda _fact, key: str(tmp_path / key))
    monkeypatch.setattr(landing, "delta_storage_options", dict)

    def read(key):
        uri = str(tmp_path / key)
        return (
            pl.from_arrow(DeltaTable(uri).to_pyarrow_table())
            if DeltaTable.is_deltatable(uri)
            else None
        )

    read.version = lambda key: DeltaTable(str(tmp_path / key)).version()
    return read


@pytest.fixture
def withdraw(monkeypatch):
    def set_withdrawals(*withdrawals):
        monkeypatch.setattr(landing, "load_withdrawals", lambda: list(withdrawals))

    return set_withdrawals


def logged(logs, event):
    return next((entry for entry in logs if entry["event"] == event), None)


def quotes(*days, symbols=FUNDS, close=10.0):
    rows = [(symbol, day, close) for symbol in symbols for day in days]
    return pl.DataFrame(
        rows, schema={"symbol": pl.String, "date": pl.Date, "close": pl.Float64}, orient="row"
    )


def observations(values):
    columns = {"date": list(values), "value": list(values.values())}
    return pl.DataFrame(columns, schema={"date": pl.Date, "value": pl.Float64})


def registered(key):
    series = load_registry().series[key]
    if key != ETF:
        return series
    return series.model_copy(update={"symbols": [{"symbol": fund} for fund in FUNDS]})


def land(key, frame, **options):
    return landing.land_bronze(registered(key), frame, **options)


def gauge(pushed, name="ofl_stored_days_not_sent", key=ETF):
    return pushed[key][name][1]


def gauge_date(pushed, name, key=ETF):
    return datetime.fromtimestamp(gauge(pushed, name, key), UTC).date()


def stored_days(frame, **only):
    return frame.filter(**only)["date"].sort().to_list()


def collect_yahoo(monkeypatch, frame):
    monkeypatch.setattr(yahoo, "fetch_yahoo", lambda _symbols: frame)
    return run_ingestion(registered(ETF))


def test_a_day_that_yahoo_stops_sending_stays_and_is_reported_until_it_comes_back(
    monkeypatch, bronze, pushed
):
    collect_yahoo(monkeypatch, quotes(THURSDAY, FRIDAY))
    before = bronze(ETF)
    assert gauge(pushed) == 0

    with capture_logs() as logs:
        collect_yahoo(monkeypatch, quotes(THURSDAY, MONDAY, close=11.0))
    after = bronze(ETF)
    for fund in FUNDS:
        assert stored_days(after, symbol=fund) == [THURSDAY, FRIDAY, MONDAY]
    # The kept rows are the old ones to the last column, so their load can still be traced.
    assert (
        after.filter(date=FRIDAY).sort("symbol").equals(before.filter(date=FRIDAY).sort("symbol"))
    )

    labels = pushed[ETF]["ofl_stored_days_not_sent"][0]
    assert gauge(pushed) == ONE_DAY_OF_EVERY_FUND
    assert gauge_date(pushed, "ofl_stored_days_not_sent_first_timestamp_seconds") == FRIDAY
    assert gauge_date(pushed, "ofl_stored_days_not_sent_last_timestamp_seconds") == FRIDAY
    assert gauge(pushed, "ofl_ingest_failed") == 0
    entry = logged(logs, "stored_days_not_sent")
    assert entry["log_level"] == "error"
    assert f"{FUNDS[0]} {FRIDAY}" in entry["newest"]

    # The next run finds the same gap: same labels and value, so it is the same alert.
    collect_yahoo(monkeypatch, quotes(THURSDAY, MONDAY))
    assert pushed[ETF]["ofl_stored_days_not_sent"] == (labels, ONE_DAY_OF_EVERY_FUND)

    collect_yahoo(monkeypatch, quotes(THURSDAY, FRIDAY, MONDAY))
    assert pushed[ETF]["ofl_stored_days_not_sent"] == (labels, 0)
    assert gauge(pushed, "ofl_stored_days_not_sent_first_timestamp_seconds") == 0
    assert bronze(ETF).height == len(FUNDS) * 3


@pytest.mark.parametrize("no_close", [None, float("nan")], ids=["null", "nan"])
def test_yahoo_takes_back_an_incomplete_day_and_drops_a_complete_one(
    monkeypatch, bronze, pushed, no_close
):
    unfinished, *others = FUNDS
    friday = [quotes(FRIDAY, symbols=[unfinished], close=no_close), quotes(FRIDAY, symbols=others)]
    collect_yahoo(monkeypatch, pl.concat([quotes(THURSDAY), *friday]))
    # While Yahoo sends the incomplete day, it is stored as it came.
    assert stored_days(bronze(ETF), symbol=unfinished) == [THURSDAY, FRIDAY]

    with capture_logs() as logs:
        collect_yahoo(monkeypatch, quotes(THURSDAY, MONDAY))
    assert stored_days(bronze(ETF), symbol=unfinished) == [THURSDAY, MONDAY]
    for fund in others:
        assert stored_days(bronze(ETF), symbol=fund) == [THURSDAY, FRIDAY, MONDAY]
    assert gauge(pushed) == len(others)
    entry = logged(logs, "days_taken_back")
    assert entry["newest"] == [f"{unfinished} {FRIDAY}"]
    assert "without close" in entry["reason"]


def test_an_incomplete_day_is_replaced_once_the_source_completes_it(bronze, pushed):
    land(ETF, quotes(FRIDAY, close=None))
    with capture_logs() as logs:
        land(ETF, quotes(FRIDAY, close=11.0))
    assert logged(logs, "days_taken_back") is None
    assert set(bronze(ETF)["close"]) == {11.0}
    assert bronze(ETF).height == len(FUNDS)
    assert gauge(pushed) == 0


def test_an_empty_answer_leaves_even_an_incomplete_day_and_does_not_say_it_left(bronze, pushed):
    land(ETF, pl.concat([quotes(THURSDAY), quotes(FRIDAY, close=None)]))
    before = bronze(ETF)
    with capture_logs() as logs:
        land(ETF, quotes())
    assert bronze(ETF).equals(before)
    assert gauge(pushed) == len(FUNDS)
    assert logged(logs, "days_taken_back") is None


@pytest.mark.parametrize("no_close", [None, float("nan")], ids=["null", "nan"])
def test_a_complete_day_never_gives_way_to_an_incomplete_one(bronze, pushed, no_close):
    broken, *others = FUNDS
    land(ETF, quotes(THURSDAY, FRIDAY))
    before = bronze(ETF).filter(symbol=broken, date=FRIDAY)
    answer = [
        quotes(THURSDAY, close=11.0),
        quotes(FRIDAY, symbols=[broken], close=no_close),
        quotes(FRIDAY, symbols=others, close=11.0),
    ]
    result = land(ETF, pl.concat(answer))
    after = bronze(ETF)
    # One row, and it is the old one: the empty quote is not stored beside it.
    assert after.filter(symbol=broken, date=FRIDAY).equals(before)
    assert set(after.filter(date=THURSDAY)["close"]) == {11.0}
    assert set(after.filter(pl.col("symbol") != broken)["close"]) == {11.0}
    assert result["rows"] == 2 * len(FUNDS) - 1
    assert gauge(pushed) == 1

    # A complete revision still replaces it.
    land(ETF, quotes(THURSDAY, FRIDAY, close=12.0))
    assert set(bronze(ETF)["close"]) == {12.0}
    assert gauge(pushed) == 0


def test_an_answer_without_the_main_value_column_replaces_no_complete_day(bronze, pushed):
    land(ETF, quotes(FRIDAY))
    land(ETF, quotes(FRIDAY).drop("close").with_columns(open=pl.lit(1.0)))
    assert set(bronze(ETF)["close"]) == {10.0}
    assert bronze(ETF).height == gauge(pushed) == len(FUNDS)


def test_a_withdrawn_day_gives_way_to_an_incomplete_one(bronze, pushed, withdraw):
    land("selic", observations({THURSDAY: 1.0, FRIDAY: 2.0}))
    withdraw(withdrawal(FRIDAY, series="selic"))
    land("selic", observations({THURSDAY: 1.0, FRIDAY: None}))
    assert bronze("selic").sort("date")["value"].to_list() == [1.0, None]
    assert gauge(pushed, key="selic") == 0


FACTS_WITH_A_MAIN_VALUE = {
    "observation": ({}, "value"),
    "copom_expectation": ({"meeting": "R1/2027"}, "median"),
    "treasury": ({"bond": "Tesouro Prefixado", "maturity": date(2029, 1, 1)}, "sell_rate"),
    "treasury_flow": ({"bond_type": "Tesouro Prefixado", "maturity": date(2029, 1, 1)}, "value"),
}


@pytest.mark.parametrize("fact", FACTS_WITH_A_MAIN_VALUE)
def test_the_main_value_of_each_fact_decides_what_is_complete(fact):
    instrument, main_value = FACTS_WITH_A_MAIN_VALUE[fact]
    series = next(s for s in load_registry().series.values() if s.fact == fact)
    empty_but_for_the_main_value = {"date": FRIDAY, **instrument, main_value: 1.0, "other": None}
    empty_main_value = {"date": FRIDAY, **instrument, main_value: None, "other": 1.0}
    schema_overrides = {main_value: pl.Float64, "other": pl.Float64}
    complete, incomplete = (
        pl.DataFrame([row], schema_overrides=schema_overrides)
        for row in (empty_but_for_the_main_value, empty_main_value)
    )
    assert settle(complete, incomplete, series, []).kept.equals(complete)
    assert settle(incomplete, complete, series, []).kept.is_empty()


@pytest.mark.parametrize("fact", ["open_interest", "bond_trade", "derivatives_quote", "instrument"])
def test_a_fact_of_whole_days_replaces_a_day_that_came(fact):
    series = next(s for s in load_registry().series.values() if s.fact == fact)
    stored, answer = quotes(FRIDAY, symbols=["A", "B"]), quotes(FRIDAY, symbols=["A"], close=None)
    assert settle(stored, answer, series, []).kept.is_empty()


def test_a_fund_missing_from_the_answer_keeps_its_days(bronze, pushed):
    absent, *others = FUNDS
    land(ETF, quotes(THURSDAY, FRIDAY))
    land(ETF, quotes(THURSDAY, FRIDAY, MONDAY, symbols=others))
    assert stored_days(bronze(ETF), symbol=absent) == [THURSDAY, FRIDAY]
    assert stored_days(bronze(ETF), symbol=others[0]) == [THURSDAY, FRIDAY, MONDAY]
    assert gauge(pushed) == 2  # noqa: PLR2004 - Thursday and Friday of one fund


def test_a_fund_that_left_the_registry_stays_without_an_alert(bronze, pushed):
    land(ETF, quotes(FRIDAY, symbols=[*FUNDS, "GONE11.SA"]))
    land(ETF, quotes(FRIDAY))
    assert stored_days(bronze(ETF), symbol="GONE11.SA") == [FRIDAY]
    assert gauge(pushed) == 0


def test_the_funds_that_moved_to_b3_stay_in_the_yahoo_table_and_only_fixa11_alerts(bronze, pushed):
    series = load_registry().series[ETF]
    moved = list(load_registry().series["b3_cotahist"].extra["funds"]["symbol_by_ticker"].values())
    landing.land_bronze(series, quotes(THURSDAY, FRIDAY, symbols=[*moved, "FIXA11.SA"]))

    landing.land_bronze(series, quotes(THURSDAY, FRIDAY, MONDAY, symbols=["FIXA11.SA"]))
    for fund in moved:
        assert stored_days(bronze(ETF), symbol=fund) == [THURSDAY, FRIDAY]
    assert gauge(pushed) == 0
    assert gauge_date(pushed, "ofl_series_last_success_timestamp_seconds") == MONDAY

    landing.land_bronze(series, quotes(THURSDAY, MONDAY, symbols=["FIXA11.SA"]))
    assert gauge(pushed) == 1


def test_a_series_that_keeps_every_share_still_reports_them_beside_its_funds(pushed):
    series = load_registry().series["b3_cotahist"]
    every_share = {key: value for key, value in series.extra.items() if key != "tickers"}
    series = series.model_copy(update={"extra": every_share})
    landing.land_bronze(series, quotes(THURSDAY, FRIDAY, symbols=["ANYS3"]))
    landing.land_bronze(series, quotes(THURSDAY, symbols=["ANYS3"]))
    assert gauge(pushed, key=series.key) == 1


def test_the_newest_day_still_tells_the_freshness_when_the_source_drops_it(pushed):
    land(ETF, quotes(THURSDAY, FRIDAY))
    land(ETF, quotes(THURSDAY))
    assert gauge_date(pushed, "ofl_series_last_success_timestamp_seconds") == FRIDAY


@pytest.mark.parametrize("mode", ["overwrite", "replace"])
def test_an_empty_answer_erases_nothing_and_is_reported(bronze, pushed, mode):
    land(ETF, quotes(THURSDAY, FRIDAY))
    before, version = bronze(ETF), bronze.version(ETF)
    result = land(ETF, quotes(), mode=mode)
    assert result["skipped"] is True
    assert bronze.version(ETF) == version
    assert bronze(ETF).equals(before)
    assert gauge(pushed) == 2 * len(FUNDS)
    assert gauge_date(pushed, "ofl_series_last_success_timestamp_seconds") == FRIDAY

    land(ETF, quotes(THURSDAY, FRIDAY), mode=mode)
    assert gauge(pushed) == 0


def test_focus_without_rows_keeps_its_table(monkeypatch, bronze, pushed):
    focus = next(s for s in load_registry().by_handler("bacen_focus") if s.fact == "observation")
    land(focus.key, observations({FRIDAY: 4.0}))
    monkeypatch.setattr(bacen_focus, "fetch_focus", lambda _extra: [])
    run_ingestion(focus)
    assert bronze(focus.key)["value"].to_list() == [4.0]
    assert gauge(pushed, key=focus.key) == 1


def test_a_first_run_stores_the_answer_and_an_empty_first_answer_makes_no_table(bronze, pushed):
    land(ETF, quotes())
    assert bronze(ETF) is None
    land(ETF, quotes(FRIDAY))
    assert stored_days(bronze(ETF), symbol=FUNDS[0]) == [FRIDAY]
    assert gauge(pushed) == 0


def test_a_revised_value_replaces_the_stored_one(bronze, pushed):
    land("selic", observations({THURSDAY: 1.0, FRIDAY: 2.0}))
    land("selic", observations({THURSDAY: 1.5, MONDAY: 3.0}))
    stored = bronze("selic").sort("date")
    assert dict(zip(stored["date"], stored["value"], strict=True)) == {
        THURSDAY: 1.5,
        FRIDAY: 2.0,
        MONDAY: 3.0,
    }
    assert gauge(pushed, key="selic") == 1


def test_each_bond_is_told_apart_by_its_maturity_even_without_one(bronze, pushed):
    def prices(*maturities):
        rows = [("Tesouro Prefixado", maturity, FRIDAY, 9.0) for maturity in maturities]
        schema = {"bond": pl.String, "maturity": pl.Date, "date": pl.Date, "sell_rate": pl.Float64}
        return pl.DataFrame(rows, schema=schema, orient="row")

    first, second = date(2029, 1, 1), date(2032, 1, 1)
    land("tesouro_direto", prices(first, second, None))
    land("tesouro_direto", prices(first, None))
    assert bronze("tesouro_direto")["maturity"].sort(nulls_last=True).to_list() == [
        first,
        second,
        None,
    ]
    assert gauge(pushed, key="tesouro_direto") == 1


def withdrawal(day, symbol=None, series=ETF):
    return Withdrawal(series=series, symbol=symbol, reason="invented", days=(day,))


def test_a_withdrawn_day_leaves_the_table_without_an_alert(bronze, pushed, withdraw):
    land(ETF, quotes(THURSDAY, FRIDAY))
    withdraw(withdrawal(FRIDAY, FUNDS[0]))
    land(ETF, quotes(THURSDAY, symbols=FUNDS))
    assert stored_days(bronze(ETF), symbol=FUNDS[0]) == [THURSDAY]
    assert stored_days(bronze(ETF), symbol=FUNDS[1]) == [THURSDAY, FRIDAY]
    assert gauge(pushed) == len(FUNDS) - 1

    withdraw(withdrawal(FRIDAY))
    for _ in range(2):
        with capture_logs() as logs:
            land(ETF, quotes(THURSDAY))
        # The entry stays in the file for good, so a day that is gone must say nothing.
        assert not [entry["event"] for entry in logs if entry["event"].startswith("withdrawn_")]
        assert set(bronze(ETF)["date"]) == {THURSDAY}
        assert gauge(pushed) == 0


def test_a_withdrawn_day_that_the_source_still_sends_stays_and_is_noticed(bronze, withdraw):
    withdraw(withdrawal(FRIDAY, FUNDS[0]))
    with capture_logs() as logs:
        land(ETF, quotes(THURSDAY, FRIDAY))
    assert stored_days(bronze(ETF), symbol=FUNDS[0]) == [THURSDAY, FRIDAY]
    entry = logged(logs, "withdrawn_days_still_sent")
    assert entry["log_level"] == "warning"
    assert entry["newest"] == [f"{FUNDS[0]} {FRIDAY}"]


@pytest.mark.parametrize(
    ("key", "frame"),
    [(ETF, quotes(THURSDAY)), ("selic", observations({THURSDAY: 1.0}))],
    ids=["wrong symbol", "fact without instruments"],
)
def test_a_symbol_that_the_series_does_not_know_is_noticed(withdraw, key, frame):
    land(key, frame)
    withdraw(withdrawal(FRIDAY, "TYPO11.SA", series=key))
    with capture_logs() as logs:
        land(key, frame)
    assert logged(logs, "withdrawn_symbols_unknown")["symbols"] == ["TYPO11.SA"]


def test_a_listed_fund_whose_only_day_was_withdrawn_is_still_known(withdraw):
    gone, *others = FUNDS
    withdraw(withdrawal(FRIDAY, gone))
    land(ETF, quotes(THURSDAY, symbols=others))
    with capture_logs() as logs:
        land(ETF, quotes(THURSDAY, symbols=others))
    assert logged(logs, "withdrawn_symbols_unknown") is None


SINCE_2025 = "date >= DATE '2025-01-01'"


def test_a_predicate_limits_what_was_asked_for_and_not_the_protection(bronze, pushed):
    old_day = date(2024, 5, 2)
    land("b3_cotahist", quotes(old_day, THURSDAY, FRIDAY, symbols=["PETR4", "VALE3"]))
    before = bronze("b3_cotahist")
    answer = pl.concat(
        [
            quotes(THURSDAY, FRIDAY, symbols=["PETR4"]),
            quotes(THURSDAY, symbols=["VALE3"], close=12.0),
        ]
    )
    land("b3_cotahist", answer, predicate=SINCE_2025)
    after = bronze("b3_cotahist")
    assert stored_days(after, symbol="VALE3") == [old_day, THURSDAY, FRIDAY]
    assert after.filter(symbol="VALE3", date=THURSDAY)["close"].to_list() == [12.0]
    assert (
        after.filter(date=old_day).sort("symbol").equals(before.filter(date=old_day).sort("symbol"))
    )
    # The day of 2024 was not asked for, so only VALE3's Friday was not sent.
    assert gauge(pushed, key="b3_cotahist") == 1


def test_an_empty_answer_with_a_predicate_erases_nothing(bronze, pushed):
    land("b3_cotahist", quotes(date(2024, 5, 2), FRIDAY, symbols=["PETR4"]))
    before = bronze("b3_cotahist")
    land("b3_cotahist", quotes(), predicate=SINCE_2025)
    assert bronze("b3_cotahist").equals(before)
    assert gauge(pushed, key="b3_cotahist") == 1


def test_replacing_the_table_drops_what_was_stored(bronze, pushed):
    land("b3_instruments", quotes(THURSDAY, symbols=["OLD"]))
    land("b3_instruments", quotes(FRIDAY, symbols=["NEW"]), mode="replace")
    assert bronze("b3_instruments")["symbol"].to_list() == ["NEW"]
    assert gauge(pushed, key="b3_instruments") == 0


def test_a_write_that_fails_leaves_the_old_table_and_pushes_no_success(monkeypatch, bronze, pushed):
    land(ETF, quotes(THURSDAY, FRIDAY))
    before, version = bronze(ETF), bronze.version(ETF)
    pushed.clear()

    def fail(*_args, **_options):
        raise OSError("the store is away")

    monkeypatch.setattr(deltalake, "write_deltalake", fail)
    with pytest.raises(OSError, match="the store is away"):
        land(ETF, quotes(THURSDAY, close=99.0))
    assert bronze.version(ETF) == version
    assert bronze(ETF).equals(before)
    assert ETF not in pushed


def test_kept_and_new_rows_arrive_in_one_commit(bronze):
    land(ETF, quotes(THURSDAY, FRIDAY))
    version = bronze.version(ETF)
    land(ETF, quotes(THURSDAY, MONDAY))
    assert bronze.version(ETF) == version + 1


def test_a_run_that_another_one_overtook_is_refused(monkeypatch, bronze):
    land("selic", observations({THURSDAY: 1.0}))
    write = deltalake.write_deltalake

    def overtaken_write(target, rows, **options):
        monkeypatch.setattr(deltalake, "write_deltalake", write)
        land("selic", observations({THURSDAY: 1.0, FRIDAY: 2.0}))
        write(target, rows, **options)

    monkeypatch.setattr(deltalake, "write_deltalake", overtaken_write)
    with pytest.raises(deltalake.exceptions.CommitFailedError):
        land("selic", observations({THURSDAY: 1.0}))
    assert stored_days(bronze("selic")) == [THURSDAY, FRIDAY]


def test_columns_that_only_the_old_or_only_the_new_rows_have_stay(bronze):
    land(ETF, quotes(FRIDAY).with_columns(volume=pl.lit(5.0)))
    land(ETF, quotes(MONDAY).with_columns(open=pl.lit(7.0)))
    stored = bronze(ETF)
    assert stored.filter(date=FRIDAY).select("volume", "open").unique().rows() == [(5.0, None)]
    assert stored.filter(date=MONDAY).select("volume", "open").unique().rows() == [(None, 7.0)]


def test_only_the_answer_is_held_to_the_contract(monkeypatch, bronze):
    registry = load_registry()
    stricter = registry.series["selic"].model_copy(update={"max_value": 5.0})
    land("selic", observations({THURSDAY: 9.0}))
    landing.land_bronze(stricter, observations({FRIDAY: 4.0}))
    assert stored_days(bronze("selic")) == [THURSDAY, FRIDAY]

    before = bronze("selic")
    with pytest.raises(ContractBreach):
        landing.land_bronze(stricter, observations({MONDAY: 9.0}))
    assert bronze("selic").equals(before)


def test_reserves_keep_a_day_of_the_daily_series_and_drop_those_of_the_yearly_one(bronze, pushed):
    key = "reservas_internacionais"

    def snapshot(sgs_id, values):
        return observations(values).with_columns(sgs_id=pl.lit(sgs_id, dtype=pl.Int64))

    yearly_code, daily_code = 3545, load_registry().series[key].sgs_id
    land(key, observations({date(2023, 1, 1): 1.0}))
    land(key, snapshot(yearly_code, {date(2024, 1, 1): 1.0}))
    with capture_logs() as logs:
        land(key, snapshot(daily_code, {THURSDAY: 2.0, FRIDAY: 3.0}))
    assert logged(logs, "rows_of_another_sgs_code_dropped")["rows"] == 1
    assert stored_days(bronze(key)) == [THURSDAY, FRIDAY]
    assert gauge(pushed, key=key) == 0

    land(key, snapshot(daily_code, {THURSDAY: 2.0}))
    assert stored_days(bronze(key)) == [THURSDAY, FRIDAY]
    assert gauge(pushed, key=key) == 1


def test_reserves_with_an_empty_value_land_fewer_rows_than_they_announce(bronze):
    """Silver compares the two numbers, so it refuses the snapshot as a whole."""
    key = "reservas_internacionais"
    sgs_id = load_registry().series[key].sgs_id
    for friday_value in (3.0, None):
        frame = observations({THURSDAY: 2.0, FRIDAY: friday_value})
        provenance = {"sgs_id": sgs_id, "snapshot_complete": True, "snapshot_rows": frame.height}
        land(key, frame.with_columns(**{name: pl.lit(value) for name, value in provenance.items()}))
    stored = bronze(key).sort("date")
    assert stored["value"].to_list() == [2.0, 3.0]
    newest_load = stored.filter(pl.col("ingested_at") == pl.col("ingested_at").max())
    assert newest_load.height == 1
    assert newest_load["snapshot_rows"].to_list() == [2]


def test_a_long_gap_is_logged_by_its_newest_days_only():
    days = pl.date_range(date(2026, 1, 1), date(2026, 3, 1), eager=True).to_list()
    land("selic", observations(dict.fromkeys(days, 1.0)))
    with capture_logs() as logs:
        land("selic", observations({MONDAY: 1.0}))
    entry = logged(logs, "stored_days_not_sent")
    assert entry["days"] == len(days)
    assert entry["newest"] == [str(day) for day in days[-NEWEST_IN_THE_LOG:]]


def test_every_fact_of_the_registry_says_how_its_days_are_counted():
    assert {series.fact for series in load_registry().series.values()} <= set(DAY_RULES_BY_FACT)
