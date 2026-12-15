"""Independently compute twenty visible values from the public snapshot.

Usage: python live_numbers.py OUTPUT_DIRECTORY
Requires Polars. Reads only the public snapshot at https://ofl.vanir.dev.br.
"""

import calendar
import datetime
import json
import subprocess
import sys
from pathlib import Path

import polars as pl

ORIGIN = "https://ofl.vanir.dev.br/"


def download(path: str, destination: Path) -> bytes:
    """Keep every public read on the snapshot origin."""
    if ":" in path or path.startswith("/") or ".." in path.split("/"):
        raise ValueError("Expected a relative snapshot path")
    content = subprocess.run(
        ["curl", "--fail", "--silent", "--show-error", "--max-time", "30", ORIGIN + path],
        check=True,
        capture_output=True,
    ).stdout
    destination.write_bytes(content)
    return content


def shift(date: str, months: int) -> str:
    """Clamp a calendar shift to the last day of its destination month."""
    value = datetime.date.fromisoformat(date)
    year, month = divmod(value.year * 12 + value.month - 1 + months, 12)
    return datetime.date(
        year, month + 1, min(value.day, calendar.monthrange(year, month + 1)[1])
    ).isoformat()


def format_number(value: float) -> str:
    """Match the visible Portuguese two-decimal numeric representation."""
    return f"{value:,.2f}".replace(",", "_").replace(".", ",").replace("_", ".")


def expected_numbers(rows: dict[str, list[tuple[str, float]]]) -> list[dict]:
    """Calculate ten independently derived fields for each public series page."""
    ipca_months = list({date[:7]: value for date, value in rows["ipca"]}.values())[-12:]
    product = 1.0
    for value in ipca_months:
        product *= 1 + value / 100
    inflation = (product - 1) * 100
    output = []
    for key in ["selic_meta", "ipca"]:
        points = rows[key]
        date, latest = points[-1]
        cutoff = shift(date, -24)
        annual_base = next(value for day, value in reversed(points) if day <= shift(date, -12))
        selected = [value for day, value in points if day > cutoff]
        monthly = list({day[:7]: (day, value) for day, value in points if day > cutoff}.values())
        changes = [
            (day, value - points[index - 1][1])
            for index, (day, value) in enumerate(points)
            if index and value != points[index - 1][1]
        ]
        movements = [
            (day, value - monthly[index - 1][1])
            for index, (day, value) in enumerate(monthly)
            if index and day > cutoff
        ]
        measured = (
            [value for day, value in changes if day > cutoff]
            if key == "selic_meta"
            else [value for _, value in movements]
        )
        latest_change = (
            changes[-1][1]
            if key == "selic_meta"
            else next((value for _, value in reversed(movements) if value), 0)
        )
        values = [
            latest,
            latest - annual_base,
            min(selected),
            max(selected),
            latest_change,
            sum(value != 0 for value in measured),
            sum(value > 0 for value in measured),
            sum(value < 0 for value in measured),
            inflation,
            rows["over"][-1][1],
        ]
        names = [
            "atual",
            "variacao_12m",
            "minima",
            "maxima",
            "ultima_mudanca",
            "mudancas",
            "altas",
            "quedas",
            "ipca_12m",
            "selic_anualizada",
        ]
        for name, value in zip(names, values, strict=True):
            text = (
                str(int(value))
                if name in {"mudancas", "altas", "quedas"}
                else format_number(
                    abs(value) if name in {"variacao_12m", "ultima_mudanca"} else value
                )
            )
            output.append({"series": key, "field": name, "value": value, "text": text})
    return output


def main(destination: Path) -> None:
    """Retain the pinned public data and its independently computed checks."""
    destination.mkdir(parents=True, exist_ok=True)
    latest = json.loads(download("latest.json", destination / "latest.json"))
    manifest = json.loads(download(latest["manifest"], destination / "manifest.json"))
    observations = destination / "observations.parquet"
    download(manifest["observations"]["path"], observations)
    frame = pl.read_parquet(observations)
    rows = {}
    for key in ["selic_meta", "ipca", "over"]:
        rows[key] = [
            (day.isoformat(), value)
            for day, value in frame.filter(pl.col("series_id") == key)
            .select("date", "value")
            .sort("date")
            .iter_rows()
            if value is not None
        ]
    result = {"snapshot": latest["run_id"], "checks": expected_numbers(rows)}
    (destination / "expected.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2) + "\n"
    )


if __name__ == "__main__":
    main(Path(sys.argv[1]))
