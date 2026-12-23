"""The expiry of B3's interest rate futures, read from the contract code.

A code is the product, a month letter and a two-digit year: ``DI1F27`` is the DI of January 2027. B3 sets the
day in the specification of each product:

- DI1 expires on the first business day of the month.
- DAP (IPCA coupon, the real rate) expires on the 15th or, when there is no trading on it, on the next session:
  https://www.b3.com.br/pt_br/produtos-e-servicos/negociacao/juros/futuro-de-cupom-de-ipca.htm

Neither rule can land on 20 November, so an expiry does not depend on when the market learned of that holiday.

B3's instrument register also gives the date, but it only covers the contracts listed on the day of the snapshot,
so older and newer contracts need the rule. Other futures expire on other days and keep the date of the register.
"""

from __future__ import annotations

import re
from datetime import date
from typing import Literal

import polars as pl

from ofl.business_calendar import business_day_on_or_after, first_business_day

MONTH_LETTERS = "FGHJKMNQUVXZ"

RateFuture = Literal["DI1", "DAP"]

_RATE_FUTURE_CODE = re.compile(rf"(DI1|DAP)([{MONTH_LETTERS}])([0-9]{{2}})")
_CENTURY = 2000
_DAP_EXPIRY_DAY = 15


def contract_month(symbol: str, product: RateFuture) -> tuple[int, int] | None:
    """The year and month in the code, or None when ``symbol`` is not a contract of ``product``."""
    match = _RATE_FUTURE_CODE.fullmatch(symbol)
    if match is None or match[1] != product:
        return None
    return _CENTURY + int(match[3]), MONTH_LETTERS.index(match[2]) + 1


def di_expiry(symbol: str) -> date | None:
    """The expiry of a DI1 contract, or None when ``symbol`` is not the code of one."""
    year_and_month = contract_month(symbol, "DI1")
    if year_and_month is None:
        return None
    return first_business_day(*year_and_month)


def dap_expiry(symbol: str) -> date | None:
    """The expiry of a DAP contract, or None when ``symbol`` is not the code of one."""
    year_and_month = contract_month(symbol, "DAP")
    if year_and_month is None:
        return None
    return business_day_on_or_after(date(*year_and_month, _DAP_EXPIRY_DAY))


def rate_future_expiry(symbol: str) -> date | None:
    """The expiry of a DI1 or DAP contract, or None when ``symbol`` is the code of neither."""
    return di_expiry(symbol) or dap_expiry(symbol)


def di_expiry_table() -> pl.DataFrame:
    """Every possible DI1 code (2000 to 2099) with its expiry, for the SQL marts to join."""
    symbols = [f"DI1{letter}{year:02d}" for year in range(100) for letter in MONTH_LETTERS]
    return pl.DataFrame(
        {
            "symbol": symbols,
            "expiration_date": [di_expiry(symbol) for symbol in symbols],
        }
    )
