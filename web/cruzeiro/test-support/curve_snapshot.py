"""Build a local release of the curve page, for the visual comparison only. Never publish it.

Usage: PYTHONPATH=REPOSITORY python curve_snapshot.py APPROVED_BONDS_HTML OUTPUT_DIRECTORY
Requires what bonds_snapshot.py does. The quotes of Tesouro Direto and the Selic target are the open
data of the approved bonds page.

The contracts of B3's futures are made up here, because the real ones may not be redistributed. A
comparison with the approved curve page needs its own contracts: a script in a scratch folder calls
`build_curve_release` with them.
"""

import json
import math
import sys
from datetime import date, timedelta
from pathlib import Path

import polars as pl
from bonds_snapshot import OPEN, RELEASE, approved_data, build_release, quote_rows, write_mart
from mock_snapshot import write_json

from ofl.business_calendar import is_business_day
from ofl.rate_futures_curve import rate_futures_tables
from ofl.treasury_curve import treasury_curve_tables

SITE_SLICE = {"redistribution": "derived", "download": False}
FIRST_FUTURES_DAY = date(2025, 12, 19)
LAST_FUTURES_DAY = date(2026, 12, 21)
# One day in the middle has no DAP, which is a state of the page.
MADE_UP_DAY_WITHOUT_DAP = date(2026, 5, 20)
# DI1 trades in January and in the first quarters. The other months are listed, and never drawn.
QUARTER_LETTERS = "FJNV"
THIN_LETTERS = "GH"


def made_up_settlements() -> pl.DataFrame:
    """Smooth invented rates for DI1 and DAP on every business day. No number comes from B3."""
    rows = []
    day = FIRST_FUTURES_DAY
    while day <= LAST_FUTURES_DAY:
        if is_business_day(day):
            rows.extend(_made_up_day(day))
        day += timedelta(days=1)
    return pl.DataFrame(
        rows, schema=["trade_date", "symbol", "rate", "contracts_traded"], orient="row"
    )


def _made_up_day(day: date) -> list[tuple[date, str, float, int]]:
    drift = math.sin((day - FIRST_FUTURES_DAY).days / 60)
    rows = []
    for year in range(day.year % 100 + 1, 38):
        distance = year - day.year % 100
        for letter in QUARTER_LETTERS + THIN_LETTERS:
            is_liquid = letter == "F" or (letter in QUARTER_LETTERS and distance == 1)
            rate = round(10 + drift + 2 * math.exp(-distance / 4), 3)
            rows.append((day, f"DI1{letter}{year:02d}", rate, 25_000 if is_liquid else 40))
        if day != MADE_UP_DAY_WITHOUT_DAP:
            letter = "K" if year % 2 else "Q"
            real_rate = round(5 + drift / 2 + math.exp(-distance / 3), 3)
            rows.append((day, f"DAP{letter}{year:02d}", real_rate, 3_000))
    return rows


def treasury_quotes(data: dict) -> pl.DataFrame:
    """The sell rates of the approved bonds page, as the lakehouse keeps them."""
    quotes, _ = quote_rows(data)
    sell_rate = pl.col("yield").cast(pl.Float64).alias("sell_rate")
    rates = pl.DataFrame(quotes, infer_schema_length=None)
    return rates.select("date", "bond", "maturity", sell_rate).drop_nulls("sell_rate")


def curve_marts(root: Path, data: dict, settlements: pl.DataFrame) -> list[dict]:
    """Compute the four tables as the gold run does, and write them as the publisher does."""
    treasury = treasury_curve_tables(treasury_quotes(data))
    futures = rate_futures_tables(settlements)
    bonds = treasury.bond_days.sort("trade_date", "bond_key")
    bond_terms = treasury.term_days.sort("trade_date", "term_years")
    contracts = futures.contract_days.sort("trade_date", "symbol")
    contract_terms = futures.term_days.sort("trade_date", "term_years")
    tesouro = ["tesouro_direto"]
    b3 = ["b3_deriv_quotes"]
    return [
        write_mart(root, "mart_treasury_bond_daily", bonds, tesouro, OPEN),
        write_mart(root, "mart_treasury_curve_terms", bond_terms, tesouro, OPEN),
        write_mart(root, "mart_rate_futures_daily", contracts, b3, SITE_SLICE),
        write_mart(root, "mart_rate_futures_curve_terms", contract_terms, b3, SITE_SLICE),
    ]


def build_curve_release(bonds_page: Path, root: Path, settlements: pl.DataFrame) -> None:
    """Add the tables of the curves to the local release of the bonds page."""
    build_release(bonds_page, root)
    marts = curve_marts(root, approved_data(bonds_page), settlements)
    path = root / RELEASE / "manifest.json"
    manifest = json.loads(path.read_text())
    replaced = {mart["name"] for mart in marts}
    manifest["marts"] = [mart for mart in manifest["marts"] if mart["name"] not in replaced] + marts
    write_json(path, manifest)


if __name__ == "__main__":
    build_curve_release(Path(sys.argv[1]), Path(sys.argv[2]), made_up_settlements())
