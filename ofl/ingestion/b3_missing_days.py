"""Notice the trading days that a daily B3 series should have stored and did not.

A day is missing when nothing of it is stored, or when one of the contract groups the series must have is not.
Nothing is collected again here: B3 is asked for old days only when a person starts a window load.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date

import polars as pl

from ofl.b3_trading_days import (
    KnownAbsence,
    last_day_with_a_file_due,
    load_known_absences,
    previous_trading_day,
    trading_days,
)
from ofl.ingestion.landing import read_bronze
from ofl.platform.logging import get_logger
from ofl.platform.metrics import record_missing_days
from ofl.registry import Series

log = get_logger(__name__)

EVERY_CONTRACT = "every contract"


@dataclass(frozen=True)
class MissingDay:
    day: date
    contracts: tuple[str, ...]  # the groups that lack, or EVERY_CONTRACT alone


@dataclass(frozen=True)
class MissingWindow:
    """Trading days in a row that lack the same contracts, as a person would ask for them."""

    first: date
    last: date
    contracts: tuple[str, ...]

    @property
    def window(self) -> str:
        return f"{self.first}..{self.last}"

    def __str__(self) -> str:
        return f"{self.window} ({', '.join(self.contracts)})"


def find_missing_days(
    stored: pl.DataFrame,
    expected_days: Iterable[date],
    contract_groups: list[str],
    absences: list[KnownAbsence],
) -> list[MissingDay]:
    """Compare the stored ``date`` and ``symbol`` pairs with the expected days, leaving out the known absences."""
    stored_days = set(stored["date"].to_list())
    days_of_group = {
        group: set(stored.filter(pl.col("symbol").str.starts_with(group))["date"].to_list())
        for group in contract_groups
    }
    known = {(day, absence.contract_group) for absence in absences for day in absence.days}
    missing = []
    for day in expected_days:
        if (day, None) in known:
            continue
        if day not in stored_days:
            missing.append(MissingDay(day, (EVERY_CONTRACT,)))
            continue
        lacking = tuple(
            group
            for group in contract_groups
            if day not in days_of_group[group] and (day, group) not in known
        )
        if lacking:
            missing.append(MissingDay(day, lacking))
    return missing


def missing_windows(missing: list[MissingDay]) -> list[MissingWindow]:
    """Join the missing days that follow one another on B3's calendar and lack the same contracts."""
    windows: list[MissingWindow] = []
    for item in missing:
        latest = windows[-1] if windows else None
        if (
            latest
            and latest.contracts == item.contracts
            and latest.last == previous_trading_day(item.day)
        ):
            windows[-1] = MissingWindow(latest.first, item.day, item.contracts)
        else:
            windows.append(MissingWindow(item.day, item.day, item.contracts))
    return windows


def report_missing_days(series: Series, today: date) -> None:
    """Set the missing-day gauges of ``series`` and log what is missing, with the load that brings it.

    The check starts at ``history_from`` in the registry, or at the first stored day without one.
    """
    history_from = series.extra.get("history_from")
    first = date.fromisoformat(history_from) if history_from else None
    stored = read_bronze(series, ["date", "symbol"], since=first)
    if stored is None:
        stored = pl.DataFrame(schema={"date": pl.Date, "symbol": pl.String})
    first = first or stored["date"].min()
    if first is None:
        log.warning(
            "b3_missing_days_not_checked", series=series.key, detail="nothing is stored yet"
        )
        return

    absences = [
        absence for absence in load_known_absences() if absence.file == series.extra["file"]
    ]
    expected_days = trading_days(first, last_day_with_a_file_due(today))
    missing = find_missing_days(
        stored, expected_days, series.extra.get("contract_groups", []), absences
    )
    record_missing_days(series, [item.day for item in missing])
    if not missing:
        log.info(
            "b3_no_missing_days",
            series=series.key,
            first=str(first),
            trading_days=len(expected_days),
        )
        return
    windows = missing_windows(missing)
    log.error(
        "b3_missing_days",
        series=series.key,
        days=len(missing),
        windows=[str(window) for window in windows],
        load_with=[
            f"OFL_B3_WINDOW={window.window} ofl ingest --series {series.key}" for window in windows
        ],
        if_b3_file_lacks_them="add the days to sources/b3_known_absences.yml",
    )
