"""The Tesouro Direto curves of each trade date, from the bonds quoted on it.

A bond that pays everything at maturity gives the rate of its term, so those bonds are the vertices from which
rates at other terms are interpolated. A bond with half-yearly coupons only extends the drawn curve past the
longest of them, and never takes the place of another bond that matures on the same day.

Every value belongs to one bond (``bond_key``) or to one fixed term, so a history never moves from one bond to
another. Business days count the holidays known on the trade date.

The tables start on ``FIRST_TRADE_DATE``. The day each bond was first quoted still looks at the whole source.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import date
from itertools import groupby
from operator import attrgetter, itemgetter
from typing import Any, Literal, NamedTuple

import polars as pl

from ofl.bond_identity import bond_key, family_of_tesouro_product
from ofl.business_calendar import add_business_days, business_days_between
from ofl.interest_rate_curve import (
    BUSINESS_DAYS_A_YEAR,
    Vertex,
    forward_rates,
    implied_inflation,
    implied_inflation_at,
    rate_at,
)

# Tesouro Direto prices give back the business days counted from the trade date only from this day on. Up to the
# Friday before, they count one day less, so the terms used here would not be the ones behind the published rates.
FIRST_TRADE_DATE = date(2021, 9, 13)

FIXED_TERMS_IN_YEARS = (1, 2, 3, 4, 5, 7, 10)

# The price of a bond about to mature moves its annual rate too much for it to be part of a curve.
MINIMUM_CALENDAR_DAYS = 30


@dataclass(frozen=True)
class CurveBonds:
    """The bond families of one curve."""

    zero_coupon: str
    with_coupons: str


CurveName = Literal["nominal", "real"]

CURVE_BONDS: dict[CurveName, CurveBonds] = {
    "nominal": CurveBonds(zero_coupon="LTN", with_coupons="NTN-F"),
    "real": CurveBonds(zero_coupon="NTN-B Principal", with_coupons="NTN-B"),
}


class BondQuote(NamedTuple):
    """The sell rate of one bond on one trade date, in percent a year."""

    trade_date: date
    bond_key: str
    family: str
    maturity: date
    rate: float
    first_quote_date: date
    business_days: int


class BondDay(NamedTuple):
    """One bond on one trade date.

    ``curve`` names the curve the bond is drawn on. ``implied_inflation`` is at the maturity of the bond, and
    ``forward_rate`` runs to it from the previous maturity of a fixed-rate bond without coupons, or from the
    trade date. Each is None when the bond has no such value.
    """

    trade_date: date
    bond_key: str
    maturity: date
    business_days: int
    rate: float
    curve: CurveName | None
    implied_inflation: float | None
    forward_rate: float | None
    first_quote_date: date


class TermDay(NamedTuple):
    """The rates at one fixed term on one trade date, each None when no two bonds enclose the term."""

    trade_date: date
    term_years: int
    term_date: date
    nominal_rate: float | None
    real_rate: float | None
    implied_inflation: float | None


class TreasuryCurveTables(NamedTuple):
    bond_days: pl.DataFrame
    term_days: pl.DataFrame


_BOND_DAY_SCHEMA = {
    "trade_date": pl.Date,
    "bond_key": pl.String,
    "maturity": pl.Date,
    "business_days": pl.Int32,
    "rate": pl.Float64,
    "curve": pl.String,
    "implied_inflation": pl.Float64,
    "forward_rate": pl.Float64,
    "first_quote_date": pl.Date,
}

_TERM_DAY_SCHEMA = {
    "trade_date": pl.Date,
    "term_years": pl.Int32,
    "term_date": pl.Date,
    "nominal_rate": pl.Float64,
    "real_rate": pl.Float64,
    "implied_inflation": pl.Float64,
}


class DayCurves:
    """The bonds of one trade date that are long enough for a curve, by family and maturity."""

    def __init__(self, quotes: Sequence[BondQuote]):
        self._by_family: dict[str, list[BondQuote]] = {}
        for quote in sorted(quotes, key=attrgetter("maturity")):
            if (quote.maturity - quote.trade_date).days >= MINIMUM_CALENDAR_DAYS:
                self._by_family.setdefault(quote.family, []).append(quote)

    def bonds(self, family: str) -> list[BondQuote]:
        return self._by_family.get(family, [])

    def vertices(self, family: str) -> list[Vertex]:
        return [Vertex(bond.business_days, bond.rate) for bond in self.bonds(family)]

    def curve_by_bond(self) -> dict[str, CurveName]:
        """The curve each bond is drawn on: bonds without coupons, then longer ones with coupons."""
        drawn: dict[str, CurveName] = {}
        for curve, families in CURVE_BONDS.items():
            zero_coupon = self.bonds(families.zero_coupon)
            longest = zero_coupon[-1].maturity if zero_coupon else date.min
            longer = [bond for bond in self.bonds(families.with_coupons) if bond.maturity > longest]
            drawn |= {bond.bond_key: curve for bond in [*zero_coupon, *longer]}
        return drawn

    def implied_inflation_by_bond(self) -> dict[str, float]:
        """The implied inflation at the maturity of each bond where both curves have a rate.

        Past the last value from bonds without coupons, a fixed-rate bond with coupons is compared with the
        IPCA bonds that also pay them.
        """
        nominal = CURVE_BONDS["nominal"]
        real = CURVE_BONDS["real"]
        nominal_curve = self.vertices(nominal.zero_coupon)
        real_curve = self.vertices(real.zero_coupon)
        implied = {}
        longest = date.min
        for bond in [*self.bonds(nominal.zero_coupon), *self.bonds(real.zero_coupon)]:
            inflation = implied_inflation_at(nominal_curve, real_curve, bond.business_days)
            if inflation is not None:
                implied[bond.bond_key] = inflation
                longest = max(longest, bond.maturity)
        real_with_coupons = self.vertices(real.with_coupons)
        for bond in self.bonds(nominal.with_coupons):
            real_rate = rate_at(real_with_coupons, bond.business_days)
            if bond.maturity > longest and real_rate is not None:
                implied[bond.bond_key] = implied_inflation(bond.rate, real_rate)
        return implied

    def forward_rate_by_bond(self) -> dict[str, float]:
        """The forward rate that ends at each fixed-rate bond without coupons."""
        family = CURVE_BONDS["nominal"].zero_coupon
        keys = [bond.bond_key for bond in self.bonds(family)]
        return dict(zip(keys, forward_rates(self.vertices(family)), strict=True))

    def terms(self, trade_date: date) -> Iterator[TermDay]:
        nominal_curve = self.vertices(CURVE_BONDS["nominal"].zero_coupon)
        real_curve = self.vertices(CURVE_BONDS["real"].zero_coupon)
        for years in FIXED_TERMS_IN_YEARS:
            days = years * BUSINESS_DAYS_A_YEAR
            yield TermDay(
                trade_date=trade_date,
                term_years=years,
                term_date=add_business_days(trade_date, days, known_on=trade_date),
                nominal_rate=rate_at(nominal_curve, days),
                real_rate=rate_at(real_curve, days),
                implied_inflation=implied_inflation_at(nominal_curve, real_curve, days),
            )


def treasury_curve_tables(quotes: pl.DataFrame) -> TreasuryCurveTables:
    """Every bond and every fixed term of each trade date since ``FIRST_TRADE_DATE``, for the SQL marts.

    ``quotes`` has the columns ``date``, ``bond``, ``maturity`` and ``sell_rate`` of ``fact_treasury``, with the
    rows of Tesouro Direto alone and all of their history. Raises ``ValueError`` with the trade date when the
    quotes of a day cannot make a curve.
    """
    bond_days: list[BondDay] = []
    term_days: list[TermDay] = []
    rows = _quotes_with_identity(quotes).iter_rows(named=True)
    for trade_date, day_rows in groupby(rows, key=itemgetter("trade_date")):
        try:
            bonds = [_bond_quote(row) for row in day_rows]
            curves = DayCurves(bonds)
            bond_days.extend(_bond_days(bonds, curves))
            term_days.extend(curves.terms(trade_date))
        except (ValueError, ArithmeticError) as error:
            raise ValueError(f"no Tesouro curve can be computed for {trade_date}: {error}") from error
    return TreasuryCurveTables(
        pl.DataFrame(bond_days, schema=_BOND_DAY_SCHEMA, orient="row"),
        pl.DataFrame(term_days, schema=_TERM_DAY_SCHEMA, orient="row"),
    )


def _quotes_with_identity(quotes: pl.DataFrame) -> pl.DataFrame:
    """The quotes since ``FIRST_TRADE_DATE``, by trade date, with the key, family and first quote of each bond."""
    family = family_of_tesouro_product(pl.col("bond"))
    every_quote = quotes.select(
        pl.col("date").alias("trade_date"),
        bond_key(family, pl.col("maturity")).alias("bond_key"),
        family.alias("family"),
        pl.col("maturity"),
        pl.col("sell_rate").alias("rate"),
    ).with_columns(pl.col("trade_date").min().over("bond_key").alias("first_quote_date"))
    return every_quote.filter(pl.col("trade_date") >= FIRST_TRADE_DATE).sort("trade_date", "bond_key")


def _bond_quote(row: dict[str, Any]) -> BondQuote:
    trade_date = row["trade_date"]
    business_days = business_days_between(trade_date, row["maturity"], known_on=trade_date)
    return BondQuote(**row, business_days=business_days)


def _bond_days(bonds: Sequence[BondQuote], curves: DayCurves) -> Iterator[BondDay]:
    drawn_on = curves.curve_by_bond()
    implied = curves.implied_inflation_by_bond()
    forwards = curves.forward_rate_by_bond()
    for bond in bonds:
        key = bond.bond_key
        yield BondDay(
            trade_date=bond.trade_date,
            bond_key=key,
            maturity=bond.maturity,
            business_days=bond.business_days,
            rate=bond.rate,
            curve=drawn_on.get(key),
            implied_inflation=implied.get(key),
            forward_rate=forwards.get(key),
            first_quote_date=bond.first_quote_date,
        )
