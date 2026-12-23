"""The nominal and real curves of each trade date, from B3's DI1 and DAP futures.

DI1 gives the nominal curve and DAP the real one. The rates at fixed terms are interpolated through every contract
with the minimum term, traded or not. The curve that a page draws joins only the liquid contracts, chosen on each
trade date (``CURVE_RULES`` in ofl/interest_rate_curve.py).

Business days count the holidays known on the trade date. The expiry comes from the contract code, because B3's
register lacks the contracts that have expired.

B3's rates, and everything computed from them, are private: they never enter a download, the API or MCP.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from datetime import date
from itertools import groupby
from operator import itemgetter
from typing import NamedTuple

import polars as pl

from ofl.business_calendar import business_days_between
from ofl.futures_contract import RateFuture, rate_future_expiry
from ofl.interest_rate_curve import (
    TERM_DAY_SCHEMA,
    CurveName,
    FuturesQuote,
    TermDay,
    Vertex,
    curve_quotes,
    curve_vertices,
    fixed_terms,
    forward_rates,
    implied_inflation_at,
    january_di_quotes,
    liquid_quotes,
)

CURVE_PRODUCTS: dict[CurveName, RateFuture] = {"nominal": "DI1", "real": "DAP"}


class ContractDay(NamedTuple):
    """One contract on one trade date.

    ``drawn_on_curve`` names the curve the contract is drawn on. ``implied_inflation`` is at the expiry of a DAP that the
    nominal curve reaches. ``forward_rate`` runs to a liquid January DI1 from the previous one, or from the trade
    date. Each is None when the contract has no such value.
    """

    trade_date: date
    symbol: str
    expiry: date
    business_days: int
    rate: float
    contracts_traded: int
    drawn_on_curve: CurveName | None
    implied_inflation: float | None
    forward_rate: float | None


class RateFuturesTables(NamedTuple):
    contract_days: pl.DataFrame
    term_days: pl.DataFrame


_CONTRACT_DAY_SCHEMA = {
    "trade_date": pl.Date,
    "symbol": pl.String,
    "expiry": pl.Date,
    "business_days": pl.Int32,
    "rate": pl.Float64,
    "contracts_traded": pl.Int64,
    "drawn_on_curve": pl.String,
    "implied_inflation": pl.Float64,
    "forward_rate": pl.Float64,
}


def rate_futures_tables(settlements: pl.DataFrame) -> RateFuturesTables:
    """Every DI1 and DAP contract and every fixed term of each trade date, for the SQL marts.

    ``settlements`` has the columns ``trade_date``, ``symbol``, ``rate`` and ``contracts_traded``. A symbol that is
    not the code of a DI1 or DAP future is left out. Raises ``ValueError`` with the trade date when the contracts of
    a day cannot make a curve.
    """
    contract_days: list[ContractDay] = []
    term_days: list[TermDay] = []
    rows = settlements.sort("trade_date", "symbol").iter_rows(named=True)
    for trade_date, day_rows in groupby(rows, key=itemgetter("trade_date")):
        quotes = [
            FuturesQuote(row["symbol"], expiry, row["rate"], row["contracts_traded"])
            for row in day_rows
            if (expiry := rate_future_expiry(row["symbol"])) is not None
        ]
        if not quotes:
            continue
        try:
            nominal_curve = curve_vertices(quotes, "DI1", trade_date)
            real_curve = curve_vertices(quotes, "DAP", trade_date)
            contract_days.extend(_contract_days(quotes, trade_date, nominal_curve, real_curve))
            term_days.extend(fixed_terms(trade_date, nominal_curve, real_curve))
        except (ValueError, ArithmeticError) as error:
            raise ValueError(
                f"no DI1 and DAP curves can be computed for {trade_date}: {error}"
            ) from error
    return RateFuturesTables(
        pl.DataFrame(contract_days, schema=_CONTRACT_DAY_SCHEMA, orient="row"),
        pl.DataFrame(term_days, schema=TERM_DAY_SCHEMA, orient="row"),
    )


def _contract_days(
    quotes: Sequence[FuturesQuote],
    trade_date: date,
    nominal_curve: Sequence[Vertex],
    real_curve: Sequence[Vertex],
) -> Iterator[ContractDay]:
    drawn_on = {
        quote.symbol: curve
        for curve, product in CURVE_PRODUCTS.items()
        for quote in liquid_quotes(quotes, product, trade_date)
    }
    real_symbols = [quote.symbol for quote in curve_quotes(quotes, "DAP", trade_date)]
    implied = {
        symbol: implied_inflation_at(nominal_curve, real_curve, vertex.business_days)
        for symbol, vertex in zip(real_symbols, real_curve, strict=True)
    }
    forwards = _forward_rate_by_contract(quotes, trade_date)
    for quote in quotes:
        yield ContractDay(
            trade_date=trade_date,
            symbol=quote.symbol,
            expiry=quote.expiry,
            business_days=business_days_between(trade_date, quote.expiry, known_on=trade_date),
            rate=quote.rate,
            contracts_traded=quote.contracts_traded,
            drawn_on_curve=drawn_on.get(quote.symbol),
            implied_inflation=implied.get(quote.symbol),
            forward_rate=forwards.get(quote.symbol),
        )


def _forward_rate_by_contract(quotes: Sequence[FuturesQuote], trade_date: date) -> dict[str, float]:
    """The forward rate that ends at each liquid January DI1."""
    january = january_di_quotes(quotes, trade_date)
    rates = forward_rates(curve_vertices(january, "DI1", trade_date))
    return {quote.symbol: rate for quote, rate in zip(january, rates, strict=True)}
