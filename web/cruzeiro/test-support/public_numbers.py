"""Recompute twenty overview and comparison values directly from public Parquets.

Usage: python public_numbers.py OUTPUT_DIRECTORY
Requires Polars; only reads https://ofl.vanir.dev.br.
"""

import json
import math
import sys
from pathlib import Path

import polars as pl
from live_numbers import download, shift

EXPECTED_CHECK_COUNT = 20
RESERVE_INDICATOR = 5


def monthly(rows):
    """Retain actual monthly closes without filling missing months."""
    return dict((date[:7], value) for date, value in rows)


def accumulate(rows):
    """Compound inflation using every published observation."""
    level = 100
    levels = []
    for date, value in rows:
        level *= 1 + value / 100
        levels.append((date, level))
    return levels


def comparison(rows):
    """Compute the common two-year base and its monthly return statistics."""
    keys = ["selic_meta", "eur_brl", "usd_brl", "ipca"]
    histories = [monthly(accumulate(rows[key]) if key == "ipca" else rows[key]) for key in keys]
    common = sorted(set.intersection(*(set(history) for history in histories)))
    cutoff = shift(common[-1] + "-01", -24)[:7]
    baseline = max((month for month in common if month <= cutoff), default=common[0])
    months = [month for month in common if month >= baseline]
    result = []
    for history in histories:
        levels = [history[month] / history[baseline] * 100 for month in months]
        returns = [
            (after / before - 1) * 100 for before, after in zip(levels, levels[1:], strict=False)
        ]
        average = sum(returns) / len(returns)
        volatility = math.sqrt(sum((value - average) ** 2 for value in returns) / len(returns) * 12)
        result.append(
            {
                "total": (levels[-1] / levels[0] - 1) * 100,
                "volatility": volatility,
                "returns": returns,
            }
        )
    first = result[1]["returns"]
    second = result[2]["returns"]
    first_mean = sum(first) / len(first)
    second_mean = sum(second) / len(second)
    covariance = sum(
        (one - first_mean) * (two - second_mean) for one, two in zip(first, second, strict=True)
    )
    divisor = math.sqrt(
        sum((value - first_mean) ** 2 for value in first)
        * sum((value - second_mean) ** 2 for value in second)
    )
    return result, covariance / divisor


def checks(rows, real):
    """Bind independently computed values to the visible approved elements."""
    output = []

    def add(route, selector, label, value, digits=2):
        text = f"{value:,.{digits}f}".replace(",", "_").replace(".", ",").replace("_", ".")
        output.append(
            {"route": route, "selector": selector, "label": label, "value": value, "text": text}
        )

    inflation = (
        math.prod(1 + value / 100 for value in list(monthly(rows["ipca"]).values())[-12:]) * 100
        - 100
    )
    values = [
        rows["selic_meta"][-1][1],
        inflation,
        real,
        rows["usd_brl"][-1][1],
        rows["reservas_internacionais"][-1][1] / 1000,
        rows["ibge"][-1][1],
    ]
    for index, value in enumerate(values, 1):
        add(
            "/painel",
            f".kpi:nth-child({index}) > b",
            f"indicador {index}",
            value,
            1 if index == RESERVE_INDICATOR else 2,
        )
    for key, label in [("selic_meta", "Meta da taxa Selic"), ("usd_brl", "Dólar")]:
        cutoff = shift(rows[key][-1][0], -12)
        values = [value for date, value in rows[key] if date > cutoff]
        for name, value in [("mínima", min(values)), ("máxima", max(values))]:
            add("/painel", f'.rank > div:has(b:text-is("{label}")) small', f"{key} {name}", value)
    year = rows["ipca"][-1][0][:4]
    annual = (
        math.prod(
            1 + value / 100
            for month, value in monthly(rows["ipca"]).items()
            if month.startswith(year)
        )
        - 1
    ) * 100
    add("/painel", ".heat .sum:last-child", "IPCA no ano", annual)
    items, correlation = comparison(rows)
    for index, item in enumerate(items, 1):
        add(
            "/comparar",
            f".s4 tbody tr:nth-child({index}) td:nth-child(2)",
            f"variação {index}",
            abs(item["total"]),
        )
        add(
            "/comparar",
            f".s4 tbody tr:nth-child({index}) td:nth-child(3)",
            f"volatilidade {index}",
            item["volatility"],
        )
    add(
        "/comparar",
        ".s7 tbody tr:nth-child(2) td:nth-child(4)",
        "correlação euro e dólar",
        correlation,
    )
    return output


def main(destination):
    """Pin the public release, retain its files and write twenty expectations."""
    destination.mkdir(parents=True, exist_ok=True)
    latest = json.loads(download("latest.json", destination / "latest.json"))
    manifest = json.loads(download(latest["manifest"], destination / "manifest.json"))
    download(manifest["observations"]["path"], destination / "observations.parquet")
    frame = pl.read_parquet(destination / "observations.parquet").sort("date")
    rows = {}
    for key in ["selic_meta", "eur_brl", "usd_brl", "ipca", "reservas_internacionais", "ibge"]:
        rows[key] = [
            (date.isoformat(), value)
            for date, value in frame.filter(pl.col("series_id") == key)
            .select("date", "value")
            .iter_rows()
            if value is not None
        ]
    table = next(item for item in manifest["marts"] if item["name"] == "mart_real_interest")
    download(table["path"], destination / "real.parquet")
    real = (
        pl.read_parquet(destination / "real.parquet")
        .sort("month")
        .filter(pl.col("real_interest_rate").is_not_null())["real_interest_rate"][-1]
    )
    result = {"snapshot": latest["run_id"], "checks": checks(rows, real)}
    assert len(result["checks"]) == EXPECTED_CHECK_COUNT
    (destination / "expected.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2) + "\n"
    )


if __name__ == "__main__":
    main(Path(sys.argv[1]))
