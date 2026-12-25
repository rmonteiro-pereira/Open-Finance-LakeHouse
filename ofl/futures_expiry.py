"""The expiry of B3 futures and of the options on them, worked out from the month in their code.

B3 stopped publishing its instrument register in November 2026, so a month listed since then has no published date
here. A rule is in this module only when it gives the date of every month of its asset in the last register, for at
least five months. Assets without such a rule, coffee and gold among them, stay without an expiry.

DI1 has its own module (``ofl/di_contract.py``), because it also needs the contracts that expired before the register.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import date, timedelta

import polars as pl

from ofl.b3_trading_days import is_trading_day
from ofl.di_contract import MONTH_LETTERS

ExpiryRule = Callable[[int, int], date]

# The register confirmed the rules for contracts of 2026 on. Older contracts may have followed other rules.
FIRST_YEAR = 2026
LAST_YEAR = 2060

FUTURE = "F"
OPTIONS = ("C", "P")
_WEDNESDAY = 2
_DAYS_IN_A_WEEK = 7


def _this_or_next_trading_day(day: date) -> date:
    while not is_trading_day(day):
        day += timedelta(days=1)
    return day


def first_trading_day(year: int, month: int) -> date:
    return _this_or_next_trading_day(date(year, month, 1))


def fifteenth(year: int, month: int) -> date:
    """The 15th, or the next trading day."""
    return _this_or_next_trading_day(date(year, month, 15))


def wednesday_nearest_the_fifteenth(year: int, month: int) -> date:
    """The Wednesday nearest the 15th, or the next trading day."""
    earliest = date(year, month, 12)
    days_to_wednesday = (_WEDNESDAY - earliest.weekday()) % _DAYS_IN_A_WEEK
    return _this_or_next_trading_day(earliest + timedelta(days=days_to_wednesday))


def last_trading_day(year: int, month: int) -> date:
    next_month = date(year + month // 12, month % 12 + 1, 1)
    day = next_month - timedelta(days=1)
    while not is_trading_day(day):
        day -= timedelta(days=1)
    return day


# The assets of each rule, as their codes start, for futures and for options on them.
FUTURES_RULES: dict[ExpiryRule, tuple[str, ...]] = {
    first_trading_day: ("DOL", "WDO", "DDI", "FRC", "OC1", "ARB", "ARS", "CHL", "CLP", "RUB"),
    fifteenth: ("DAP", "CCM"),
    wednesday_nearest_the_fifteenth: ("IND", "WIN", "SML"),
    last_trading_day: ("BGI", "ETH"),
}
OPTIONS_RULES: dict[ExpiryRule, tuple[str, ...]] = {
    first_trading_day: ("DOL", "WDO", "IDI"),
    fifteenth: ("CCM",),
    last_trading_day: ("BGI", "ETH"),
}


def futures_expiry_table() -> pl.DataFrame:
    """Expiry of every month a rule covers: ``month_contract`` (DOLF27), ``kind`` (F, C or P) and the date."""
    rows = []
    for rules, kinds in ((FUTURES_RULES, (FUTURE,)), (OPTIONS_RULES, OPTIONS)):
        for rule, assets in rules.items():
            for year in range(FIRST_YEAR, LAST_YEAR + 1):
                for month, letter in enumerate(MONTH_LETTERS, start=1):
                    expiry = rule(year, month)
                    rows += [(f"{asset}{letter}{year % 100:02d}", kind, asset, expiry) for asset in assets for kind in kinds]
    return pl.DataFrame(rows, schema=["month_contract", "kind", "asset", "expiration_date"], orient="row")
