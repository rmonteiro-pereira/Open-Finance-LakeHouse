"""Build a local release from the approved bonds page, for the visual comparison only. Never publish it.

Usage: PYTHONPATH=REPOSITORY python bonds_snapshot.py APPROVED_BONDS_HTML OUTPUT_DIRECTORY
Requires polars, and PyYAML and pydantic for the calendar of Copom meetings.
The approved page carries open data alone: Tesouro Direto quotes and the central bank's Selic target.
Serve OUTPUT_DIRECTORY on loopback and set SNAPSHOT_URL only for local comparisons.
"""

import json
import re
import sys
from datetime import date
from pathlib import Path

import polars as pl
from mock_snapshot import write_json

from ofl.copom_calendar import load_copom_calendars

RUN = "local-bonds-comparison"
RELEASE = f"snapshots/{RUN}"
# The header of the approved page says "Dados até 22/12/26".
LATEST_SELIC_DATE = "2026-12-22"
QUOTE_TYPES = {"pre": "prefixado", "ipca": "ipca_plus", "selic": "selic"}
OPEN = {"redistribution": "open", "download": True}
# The published files have these types. Whole numbers in the page's rows would otherwise change them.
COLUMN_TYPES = {
    "yield": pl.Float64,
    "buy_rate": pl.Float64,
    "sell_price": pl.Float64,
    "buyback_quantity": pl.Float64,
    "buyback_value": pl.Float64,
    "selic_target": pl.Float64,
    "previous_target": pl.Float64,
    "business_days": pl.Int32,
    "value": pl.Float64,
}


def approved_data(page: Path) -> dict:
    """The rows inside the approved page, which its own scripts draw from."""
    pattern = r'<script type="application/json" id="curve-data">(.*?)</script>'
    return json.loads(re.search(pattern, page.read_text(), re.DOTALL)[1])


def table(rows: list[dict]) -> pl.DataFrame:
    """The rows as a table with the types of the published files."""
    types = {name: dtype for name, dtype in COLUMN_TYPES.items() if name in rows[0]}
    return pl.DataFrame(rows, schema_overrides=types, infer_schema_length=None)


def quote_rows(data: dict) -> tuple[list[dict], list[dict]]:
    """Every quote, and what the open bond mart says about the same bond and day."""
    quotes = []
    bond_days = []
    for day, rows in zip(data["dates"], data["rows"], strict=True):
        trade_date = date.fromisoformat(day)
        for index, rate, buy_rate, price, business_days in rows:
            bond = data["bonds"][index]
            if bond.get("withoutQuote"):
                continue
            maturity = date.fromisoformat(bond["maturity"])
            quotes.append(
                {
                    "date": trade_date,
                    "bond": f"Tesouro {bond['name']}",
                    "maturity": maturity,
                    "years_to_maturity": (maturity - trade_date).days / 365.25,
                    "yield": rate,
                    "buy_rate": buy_rate,
                    "sell_price": price,
                    "bond_type": QUOTE_TYPES.get(bond["kind"], "other"),
                    "bond_key": bond["key"],
                    "source": "tesouro_direto",
                }
            )
            bond_days.append(
                {
                    "trade_date": trade_date,
                    "bond_key": bond["key"],
                    "business_days": business_days,
                    "first_quote_date": date.fromisoformat(bond["first"]),
                }
            )
    return quotes, bond_days


def sale_rows(data: dict) -> list[dict]:
    """One sale on the first day of each bond that is sold without a quote. The page reads nothing but the date."""
    rows = []
    for bond in data["bonds"]:
        if not bond.get("withoutQuote"):
            continue
        rows.append(
            {
                "date": date.fromisoformat(bond["first"]),
                "bond_key": bond["key"],
                "bond_family": bond["key"].split(":")[0],
                "bond_type": f"Tesouro {bond['name']}",
                "maturity": date.fromisoformat(bond["maturity"]),
                "sale_quantity": 1.0,
                "sale_value": 1.0,
                "sale_unit_price": 1.0,
                "buyback_quantity": None,
                "buyback_value": None,
            }
        )
    return rows


def decision_rows(data: dict) -> list[dict]:
    """The decisions with the day each came into force, which the approved page does not carry."""
    named = [item for calendar in load_copom_calendars() for item in calendar.named_meetings()]
    meetings = {meeting.date.isoformat(): (name, meeting.effective_date) for name, meeting in named}
    rows = []
    in_force_since = None
    for meeting_day, target, change in data["events"]:
        if meeting_day not in meetings:
            continue
        name, effective_date = meetings[meeting_day]
        if change:
            in_force_since = effective_date
        rows.append(
            {
                "meeting": name,
                "meeting_date": date.fromisoformat(meeting_day),
                "effective_date": effective_date,
                "selic_target": target,
                "previous_target": round(target - change / 100, 4),
                "in_force_since": in_force_since,
            }
        )
    return rows


def write_mart(root: Path, name: str, rows: pl.DataFrame, inputs: list[str], tier: dict) -> dict:
    """Write one table and describe it as the publisher does."""
    path = f"{RELEASE}/{name}.parquet"
    rows.write_parquet(root / path, row_group_size=8192)
    columns = [{"name": column, "type": str(dtype)} for column, dtype in rows.schema.items()]
    size = (root / path).stat().st_size
    entry = {"name": name, "path": path, "rows": rows.height, "bytes": size, "sha256": ""}
    # The first day of the bond days decides where the page starts.
    if "trade_date" in rows.columns:
        entry["min_date"] = str(rows["trade_date"].min())
    return entry | tier | {"columns": columns, "inputs": inputs}


def selic_catalog(decisions: list[dict]) -> dict:
    """The only series that the frame of the site needs, for the date in its header."""
    attribution = {
        "name": "Banco Central do Brasil",
        "url": "https://www.bcb.gov.br",
        "license": None,
        "license_url": None,
        "condition": "Dados locais exclusivos para comparação visual. Não publicar.",
    }
    series = {
        "key": "selic_meta",
        "name": "Selic target",
        "domain": "interest",
        "source": "bacen_sgs",
        "unit": "percent",
        "frequency": "daily",
        "redistribution": "open",
        "rows": len(decisions),
        "first_date": str(decisions[0]["effective_date"]),
        "last_date": LATEST_SELIC_DATE,
        "attribution": attribution,
    }
    return {"schema_version": 1, "series": [series]}


def build_release(page: Path, root: Path) -> None:
    """Write the tables, their manifest and the pointer that the site reads first."""
    data = approved_data(page)
    (root / RELEASE).mkdir(parents=True, exist_ok=True)
    quotes, bond_days = quote_rows(data)
    decisions = decision_rows(data)
    tesouro = ["tesouro_direto"]
    site_slice = {"redistribution": "derived", "download": False}
    flow_inputs = ["tesouro_sales", "tesouro_buybacks"]
    quote_table = table(quotes).sort("bond_key", "date")
    bond_day_table = table(bond_days).sort("trade_date", "bond_key")
    marts = [
        write_mart(root, "mart_yield_curve", quote_table, tesouro, site_slice),
        write_mart(
            root,
            "mart_yield_curve_by_day",
            quote_table.sort("date", "bond_key"),
            tesouro,
            site_slice,
        ),
        write_mart(root, "mart_treasury_flow_daily", table(sale_rows(data)), flow_inputs, OPEN),
        write_mart(root, "mart_treasury_bond_daily", bond_day_table, tesouro, OPEN),
        write_mart(root, "mart_copom_decisions", table(decisions), ["selic_meta"], OPEN),
    ]
    generated_at = f"{LATEST_SELIC_DATE}T12:00:00+00:00"
    observations = write_observations(root, decisions)
    write_json(root / RELEASE / "series.json", selic_catalog(decisions))
    manifest = {
        "schema_version": 1,
        "run_id": RUN,
        "generated_at": generated_at,
        "catalog": f"{RELEASE}/series.json",
        "observations": observations,
        "marts": marts,
        "skipped": [],
    }
    write_json(root / RELEASE / "manifest.json", manifest)
    pointer = {"run_id": RUN, "generated_at": generated_at, "manifest": f"{RELEASE}/manifest.json"}
    write_json(root / "latest.json", pointer)


def write_observations(root: Path, decisions: list[dict]) -> dict:
    """The Selic target at each change, so that the warm-up of the other pages finds a series to read."""
    path = f"{RELEASE}/observations.parquet"
    rows = [
        {"series_id": "selic_meta", "date": row["effective_date"], "value": row["selic_target"]}
        for row in decisions
    ]
    last = rows[-1] | {"date": date.fromisoformat(LATEST_SELIC_DATE)}
    observations = table([*rows, last])
    observations.write_parquet(root / path)
    size = (root / path).stat().st_size
    return {"path": path, "rows": observations.height, "series": 1, "bytes": size}


if __name__ == "__main__":
    build_release(Path(sys.argv[1]), Path(sys.argv[2]))
