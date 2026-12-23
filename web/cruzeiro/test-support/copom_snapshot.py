"""Build a local release of the Copom page, for the visual comparison only. Never publish it.

Usage: PYTHONPATH=REPOSITORY python copom_snapshot.py APPROVED_BONDS_HTML APPROVED_COPOM_HTML OUTPUT_DIRECTORY [--open-only]
Requires what bonds_snapshot.py does, and duckdb. The Focus survey and the Selic target are the open data
of the central bank in the approved pages.

The prices of B3's futures and options are made up here, because the real ones may not be redistributed. A
comparison with the approved Copom page needs its own numbers: a script in a scratch folder calls
`build_copom_release` with them. With --open-only the release has none, as before B3's slices are released.
"""

import json
import math
import sys
from datetime import date, timedelta
from pathlib import Path

import duckdb
import polars as pl
from bonds_snapshot import (
    OPEN,
    RELEASE,
    approved_data,
    build_release,
    decision_rows,
    table,
    write_mart,
)
from mock_snapshot import write_json

from ofl.business_calendar import is_business_day
from ofl.copom_calendar import FIRST_TRADE_DATE, load_copom_calendars
from ofl.copom_expectations import CopomExpectationTables, copom_expectation_tables
from ofl.futures_contract import MONTH_LETTERS
from ofl.ingestion.bacen_focus import survey_publication_date
from ofl.publish import SITE_SLICES
from ofl.transform.gold.computed_tables import register_copom_meetings
from ofl.transform.gold.runner import _model_sql

SITE_SLICE = {"redistribution": "derived", "download": False}
LAST_TRADE_DATE = date(2026, 12, 21)
# Three days in the middle lack something, which are states of the page.
MADE_UP_DAY_WITHOUT_OPTIONS = date(2026, 5, 20)
MADE_UP_DAY_WITHOUT_TRADES = date(2026, 5, 21)
# On this day a contract that ends before the next meeting has another rate than today's, which no decision explains.
MADE_UP_DAY_OF_POOR_FIT = date(2026, 9, 21)
MONTHS_AT_THE_KNOWN_RATE = 2
# The effective rate stands this far below the target in the made-up release.
MADE_UP_GAP = 0.1
OPTION_CHANGES = range(-100, 125, 25)
MEETINGS_WITH_OPTIONS = 3


def survey_table(data: dict) -> pl.DataFrame:
    """The survey of the approved page, through the query of the published mart."""
    rows = [
        {
            "date": date.fromisoformat(day),
            "published_date": survey_publication_date(date.fromisoformat(day)),
            "meeting": meeting,
            "median": float(answer["median"]),
            "minimum": float(answer["low"]),
            "maximum": float(answer["high"]),
            "respondents": answer["answers"],
        }
        for day, answers in data["surveys"].items()
        for meeting, answer in answers.items()
    ]
    with duckdb.connect(config={"threads": 1}) as connection:
        register_copom_meetings(connection)
        connection.register("fact_copom_expectation", pl.DataFrame(rows).to_arrow())
        return connection.execute(_model_sql("mart_copom_survey")).pl()


def trade_dates() -> list[date]:
    days = (LAST_TRADE_DATE - FIRST_TRADE_DATE).days
    every_day = (FIRST_TRADE_DATE + timedelta(days=count) for count in range(days + 1))
    return [day for day in every_day if is_business_day(day)]


def effective_rates(decisions: pl.DataFrame) -> pl.DataFrame:
    """A made-up effective rate on each business day, always as far below the target."""
    targets = decisions.sort("effective_date").select("effective_date", "selic_target").rows()
    rows = []
    for day in [FIRST_TRADE_DATE - timedelta(days=1), *trade_dates()]:
        target = next(rate for start, rate in reversed(targets) if start <= day)
        rows.append((day, round(target - MADE_UP_GAP, 4)))
    return pl.DataFrame(rows, schema=["date", "value"], orient="row")


def made_up_di_rates(targets: pl.DataFrame) -> pl.DataFrame:
    """Smooth invented DI1 rates around the effective one. No number comes from B3.

    The first contracts keep today's rate, because one that ends before the next meeting can have no other.
    """
    rows = []
    for day, effective in targets.rows():
        if day < FIRST_TRADE_DATE:
            continue
        drift = math.sin((day - FIRST_TRADE_DATE).days / 50) / 3
        traded = 40 if day == MADE_UP_DAY_WITHOUT_TRADES else 25_000
        for year in range(day.year, 2029):
            for letter in "FJNV":
                months = (year - day.year) * 12 + MONTH_LETTERS.index(letter) + 1 - day.month
                if months > 0:
                    distance = max(0, months - MONTHS_AT_THE_KNOWN_RATE)
                    if day == MADE_UP_DAY_OF_POOR_FIT and months == 1:
                        distance = 12
                    rate = round(effective + drift * distance / 12, 3)
                    rows.append((day, f"DI1{letter}{year % 100:02d}", rate, traded))
    schema = ["trade_date", "symbol", "rate", "contracts_traded"]
    return pl.DataFrame(rows, schema=schema, orient="row")


def made_up_options(days: list[date]) -> pl.DataFrame:
    """Invented prices for the next meetings, highest at one change and falling to both sides."""
    calendars = load_copom_calendars()
    meetings = [meeting.date for calendar in calendars for meeting in calendar.meetings]
    rows = []
    for count, day in enumerate(days):
        if day == MADE_UP_DAY_WITHOUT_OPTIONS:
            continue
        ahead = [meeting for meeting in meetings if meeting >= day][:MEETINGS_WITH_OPTIONS]
        for place, meeting in enumerate(ahead):
            centre = 25 * round(math.sin(count / 30 + place))
            for change in OPTION_CHANGES:
                price = round(max(0.0, 72 - place * 9 - abs(change - centre) * 1.1), 2)
                month = f"{MONTH_LETTERS[meeting.month - 1]}{meeting.year % 100:02d}"
                strike = f"{100_000 + change * 10:06d}"
                rows.append((day, f"CPM{month}C{strike}", price, (count % 5) * 100))
    schema = ["trade_date", "symbol", "reference_price", "contracts_traded"]
    return pl.DataFrame(rows, schema=schema, orient="row")


def made_up_expectations(survey: pl.DataFrame, decisions: pl.DataFrame) -> CopomExpectationTables:
    """The three tables of the gold run, from invented prices."""
    effective = effective_rates(decisions)
    return copom_expectation_tables(
        settlements=made_up_di_rates(effective),
        options=made_up_options(trade_dates()),
        decisions=decisions,
        effective_rates=effective,
        surveys=survey.rename({"survey_date": "date"}),
        calendars=load_copom_calendars(),
    )


def b3_marts(root: Path, tables: CopomExpectationTables) -> list[dict]:
    """Write the slices with the columns, the order and the inputs that the publisher gives them."""
    rows_by_mart = {
        "mart_copom_meeting_daily": tables.meeting_days.sort("trade_date", "meeting"),
        "mart_copom_option_prices": tables.option_prices.sort("trade_date", "meeting", "change"),
        "mart_copom_decision_eve": tables.decision_eves.sort("trade_date", "meeting"),
    }
    marts = []
    for name, rows in rows_by_mart.items():
        site_slice = SITE_SLICES[name]
        inputs = [site_slice.source, *site_slice.open_inputs]
        marts.append(write_mart(root, name, rows.select(site_slice.columns), inputs, SITE_SLICE))
    return marts


def add_effective_selic(root: Path, manifest: dict, rates: pl.DataFrame) -> None:
    """Add the open series of the effective Selic to the observations and to the catalog."""
    path = root / manifest["observations"]["path"]
    effective = rates.select(pl.lit("over").alias("series_id"), "date", "value")
    observations = pl.concat([pl.read_parquet(path), effective], how="vertical_relaxed")
    observations.write_parquet(path)
    size = path.stat().st_size
    manifest["observations"] |= {"rows": observations.height, "series": 2, "bytes": size}
    catalog_path = root / manifest["catalog"]
    catalog = json.loads(catalog_path.read_text())
    days = rates["date"]
    dates = {"rows": rates.height, "first_date": str(days.min()), "last_date": str(days.max())}
    catalog["series"].append(catalog["series"][0] | {"key": "over", "name": "Over/Selic"} | dates)
    write_json(catalog_path, catalog)


def build_copom_release(
    pages: tuple[Path, Path], root: Path, tables: CopomExpectationTables | None
) -> None:
    """Add the tables of the Copom page to the local release of the bonds page.

    Without ``tables`` the release has open data alone.
    """
    bonds_page, copom_page = pages
    build_release(bonds_page, root)
    data = approved_data(copom_page)
    decisions = table(decision_rows(data))
    marts = [
        write_mart(
            root, "mart_copom_survey", survey_table(data), ["focus_selic_por_reuniao"], OPEN
        ),
        write_mart(root, "mart_copom_decisions", decisions, ["selic_meta"], OPEN),
        *(b3_marts(root, tables) if tables else []),
    ]
    path = root / RELEASE / "manifest.json"
    manifest = json.loads(path.read_text())
    replaced = {mart["name"] for mart in marts}
    manifest["marts"] = [mart for mart in manifest["marts"] if mart["name"] not in replaced] + marts
    add_effective_selic(root, manifest, effective_rates(decisions))
    write_json(path, manifest)


def main(arguments: list[str]) -> None:
    bonds_page, copom_page, output = (Path(argument) for argument in arguments[:3])
    tables = None
    if "--open-only" not in arguments:
        data = approved_data(copom_page)
        tables = made_up_expectations(survey_table(data), table(decision_rows(data)))
    build_copom_release((bonds_page, copom_page), output, tables)


if __name__ == "__main__":
    main(sys.argv[1:])
