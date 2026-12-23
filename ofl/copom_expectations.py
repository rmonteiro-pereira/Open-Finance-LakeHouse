"""What B3's DI futures and Copom options said about each Copom meeting, on every trade date and on the eve of decisions.

This module turns the rows of a whole period into the days that ofl/copom_path.py, ofl/copom_options.py and
ofl/copom_decision_eve.py calculate, and into the tables that gold stores.

The rate known on a trade date is the target of the last decision in force. The effective rate comes out on the next
business day, so the gap between the two is the one of the last earlier day that has it.

B3's prices, and everything computed from them, are private: they never enter a download, the API or MCP.
"""

from __future__ import annotations

from bisect import bisect_right
from collections.abc import Sequence
from datetime import date
from operator import attrgetter
from typing import NamedTuple

import polars as pl

from ofl.business_calendar import business_days_between
from ofl.copom_calendar import FIRST_TRADE_DATE, CopomMeeting, YearCalendar
from ofl.copom_decision_eve import Decision, SurveyForecast, decision_eves
from ofl.copom_options import DecisionChances, OptionQuote, decision_chances
from ofl.copom_path import SelicLevel, SelicPath, estimate_selic_path
from ofl.futures_contract import di_expiry
from ofl.interest_rate_curve import FuturesQuote

# The target of a new decision may reach the series a day or two late. After that, something is wrong with the source.
MAXIMUM_TRADE_DATES_WITHOUT_TARGET = 2

# The effective rate normally is one business day old. The gap to the target is not trusted when it is much older.
MAXIMUM_EFFECTIVE_RATE_AGE = 5


class CopomExpectationTables(NamedTuple):
    meeting_days: pl.DataFrame
    option_prices: pl.DataFrame
    decision_eves: pl.DataFrame


_MEETING_DAY_SCHEMA = {
    "trade_date": pl.Date,
    "meeting": pl.String,
    "meeting_date": pl.Date,
    "di_rate": pl.Float64,
    "di_missing": pl.String,
    "largest_fit_error": pl.Float64,
    "cut": pl.Float64,
    "keep": pl.Float64,
    "hike": pl.Float64,
    "total": pl.Float64,
    "contracts_traded": pl.Int64,
    "chance_missing": pl.String,
}

_OPTION_PRICE_SCHEMA = {
    "trade_date": pl.Date,
    "meeting": pl.String,
    "change": pl.Int32,
    "price": pl.Float64,
}

_DECISION_EVE_SCHEMA = {
    "meeting": pl.String,
    "trade_date": pl.Date,
    "survey_date": pl.Date,
    "di_rate": pl.Float64,
    "di_missing": pl.String,
    "chance": pl.Float64,
    "chance_missing": pl.String,
}


class _SelicHistory:
    """The Selic target and the effective rate, as they were known on each day."""

    def __init__(
        self,
        calendars: Sequence[YearCalendar],
        targets: dict[date, float],
        effective_rates: dict[date, float],
    ) -> None:
        meetings = [meeting for calendar in calendars for meeting in calendar.meetings]
        self._meetings: list[CopomMeeting] = sorted(meetings, key=attrgetter("date"))
        self._targets = targets
        self._effective_rates = effective_rates
        self._effective_days = sorted(effective_rates)

    def target_on(self, day: date) -> float | None:
        """The target of the last decision in force on ``day``, or None when it is the newest one and has no rate yet.

        Raises ValueError when a later decision already has a rate: then this one is a hole in the series.
        """
        position = bisect_right(self._meetings, day, key=attrgetter("effective_date"))
        if position == 0:
            raise ValueError(f"no Copom decision is in force on {day}")
        meeting = self._meetings[position - 1]
        target = self._targets.get(meeting.date)
        if target is None and max(self._targets, default=date.min) > meeting.date:
            raise ValueError(
                f"the Selic target decided on {meeting.date} is missing, needed on {day}"
            )
        return target

    def known_on(self, trade_date: date) -> SelicLevel | None:
        """The target in force, less the last gap between target and effective rate already published.

        None while the target in force is not published. Raises ValueError when the effective rate is too old.
        """
        target = self.target_on(trade_date)
        published = [day for day in self._effective_days if day < trade_date]
        if not published:
            raise ValueError(f"no effective Selic rate was published before {trade_date}")
        last_day = published[-1]
        age = business_days_between(last_day, trade_date, known_on=trade_date)
        if age > MAXIMUM_EFFECTIVE_RATE_AGE:
            raise ValueError(
                f"the effective Selic rate of {last_day} is {age} business days old on {trade_date}"
            )
        earlier_target = self.target_on(last_day)
        if target is None or earlier_target is None:
            return None
        gap = earlier_target - self._effective_rates[last_day]
        return SelicLevel(target=target, effective=target - gap)


def copom_expectation_tables(
    *,
    settlements: pl.DataFrame,
    options: pl.DataFrame,
    decisions: pl.DataFrame,
    effective_rates: pl.DataFrame,
    surveys: pl.DataFrame,
    calendars: Sequence[YearCalendar],
) -> CopomExpectationTables:
    """The tables of every trade date from ``FIRST_TRADE_DATE`` on, for the SQL marts.

    The rows given start on that date. A trade date is one with a DI1 settlement or a Copom option. Without options the
    day keeps its DI estimate, and its chances carry the reason. The first two trade dates after a decision may lack its
    target and keep their chances. Raises ``ValueError`` when the whole period has no DI1, and, with the date, when a
    rate the estimate needs is missing.
    """
    selic = _SelicHistory(
        calendars,
        dict(decisions.select("meeting_date", "selic_target").iter_rows()),
        dict(effective_rates.select("date", "value").iter_rows()),
    )
    futures_by_day = _futures_by_day(settlements)
    if not futures_by_day:
        raise ValueError(f"no DI1 settlement since {FIRST_TRADE_DATE}")
    options_by_day = _options_by_day(options)
    paths: list[SelicPath] = []
    chances: list[DecisionChances] = []
    dates_without_target = 0
    for trade_date in sorted(futures_by_day.keys() | options_by_day.keys()):
        level = selic.known_on(trade_date)
        dates_without_target = dates_without_target + 1 if level is None else 0
        if dates_without_target > MAXIMUM_TRADE_DATES_WITHOUT_TARGET:
            raise ValueError(
                f"the Selic target in force on {trade_date} is missing for {dates_without_target} trade dates"
            )
        quotes = futures_by_day.get(trade_date, [])
        paths.append(estimate_selic_path(trade_date, quotes, calendars, level))
        chances.extend(decision_chances(trade_date, options_by_day.get(trade_date, []), calendars))
    return CopomExpectationTables(
        _meeting_days(paths, chances),
        _option_prices(chances),
        _decision_eves(decisions, surveys, paths, chances),
    )


def _futures_by_day(settlements: pl.DataFrame) -> dict[date, list[FuturesQuote]]:
    by_day: dict[date, list[FuturesQuote]] = {}
    columns = settlements.select("trade_date", "symbol", "rate", "contracts_traded")
    for trade_date, symbol, rate, contracts_traded in columns.iter_rows():
        expiry = di_expiry(symbol)
        if expiry is not None:
            quote = FuturesQuote(symbol, expiry, rate, contracts_traded)
            by_day.setdefault(trade_date, []).append(quote)
    return by_day


def _options_by_day(options: pl.DataFrame) -> dict[date, list[OptionQuote]]:
    by_day: dict[date, list[OptionQuote]] = {}
    columns = options.select("trade_date", "symbol", "reference_price", "contracts_traded")
    for trade_date, symbol, reference_price, contracts_traded in columns.iter_rows():
        quote = OptionQuote(symbol, reference_price, contracts_traded)
        by_day.setdefault(trade_date, []).append(quote)
    return by_day


def _meeting_days(paths: Sequence[SelicPath], chances: Sequence[DecisionChances]) -> pl.DataFrame:
    """One row per trade date and meeting ahead, with the DI estimate and the chances side by side."""
    chances_by_key = {(row.trade_date, row.meeting): row for row in chances}
    rows = []
    for path in paths:
        largest_fit_error = max((fit.error for fit in path.fits), default=None)
        for estimate in path.rates:
            chance = chances_by_key[path.trade_date, estimate.meeting]
            rows.append(
                {
                    "trade_date": path.trade_date,
                    "meeting": estimate.meeting,
                    "meeting_date": estimate.meeting_date,
                    "di_rate": estimate.rate,
                    "di_missing": estimate.missing,
                    "largest_fit_error": largest_fit_error,
                    "cut": chance.cut,
                    "keep": chance.keep,
                    "hike": chance.hike,
                    "total": chance.total,
                    "contracts_traded": chance.contracts_traded,
                    "chance_missing": chance.missing,
                }
            )
    return pl.DataFrame(rows, schema=_MEETING_DAY_SCHEMA)


def _option_prices(chances: Sequence[DecisionChances]) -> pl.DataFrame:
    rows = [
        (row.trade_date, row.meeting, change, price)
        for row in chances
        for change, price in row.prices
    ]
    return pl.DataFrame(rows, schema=_OPTION_PRICE_SCHEMA, orient="row")


def _decision_eves(
    decisions: pl.DataFrame,
    surveys: pl.DataFrame,
    paths: Sequence[SelicPath],
    chances: Sequence[DecisionChances],
) -> pl.DataFrame:
    """One row per decision taken after ``FIRST_TRADE_DATE``. The survey is named by its day, not copied."""
    decided = decisions.filter(pl.col("meeting_date") > FIRST_TRADE_DATE).sort("meeting_date")
    decision_columns = decided.select("meeting", "meeting_date", "selic_target", "previous_target")
    survey_columns = surveys.select("date", "published_date", "meeting", "median")
    eves = decision_eves(
        [Decision(*row) for row in decision_columns.iter_rows()],
        [SurveyForecast(*row) for row in survey_columns.iter_rows()],
        paths,
        chances,
    )
    rows = [
        {
            "meeting": eve.decision.meeting,
            "trade_date": eve.trade_date,
            "survey_date": eve.forecast.survey_date if eve.forecast else None,
            "di_rate": eve.di_rate,
            "di_missing": eve.di_missing,
            "chance": eve.chance,
            "chance_missing": eve.chance_missing,
        }
        for eve in eves
    ]
    return pl.DataFrame(rows, schema=_DECISION_EVE_SCHEMA)
