"""The expiry of a DI futures contract, read from its code.

A DI1 code is ``DI1``, a month letter and a two-digit year: ``DI1F27`` is January 2027. The contract expires
on the first business day of that month. B3's instrument register also gives the date, but it only covers the
contracts listed on the day of the snapshot, so older and newer contracts need the rule.

The rule is for DI1 only: other futures expire on other days and keep the date of the register.
"""

from __future__ import annotations

import re
from datetime import date

import polars as pl

from ofl.business_calendar import first_business_day

MONTH_LETTERS = "FGHJKMNQUVXZ"

_DI_CODE = re.compile(rf"DI1([{MONTH_LETTERS}])([0-9]{{2}})")
_CENTURY = 2000


def di_expiry(symbol: str) -> date | None:
    """The expiry of a DI1 contract, or None when ``symbol`` is not the code of one."""
    match = _DI_CODE.fullmatch(symbol)
    if match is None:
        return None
    month_letter, year_digits = match.groups()
    return first_business_day(_CENTURY + int(year_digits), MONTH_LETTERS.index(month_letter) + 1)


def di_expiry_table() -> pl.DataFrame:
    """Every possible DI1 code (2000 to 2099) with its expiry, for the SQL marts to join."""
    symbols = [f"DI1{letter}{year:02d}" for year in range(100) for letter in MONTH_LETTERS]
    return pl.DataFrame(
        {
            "symbol": symbols,
            "expiration_date": [di_expiry(symbol) for symbol in symbols],
        }
    )
