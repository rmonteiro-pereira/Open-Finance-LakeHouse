"""Write the made-up tables that bonds-range-case.mjs reads, with the publisher's own row layouts.

Usage: PYTHONPATH=REPOSITORY python bond_day_files.py OUTPUT_DIRECTORY
Requires duckdb. The rows are invented: 480 days of 60 bonds, enough for four row groups.
"""

import shutil
import sys
import tempfile
from pathlib import Path

import duckdb

from ofl.publish import LocalTarget, publish

TABLES = ("mart_yield_curve", "mart_yield_curve_by_day", "mart_treasury_bond_daily")
RUN = "bond-days"

QUOTES = """
CREATE TABLE mart_yield_curve AS SELECT
    DATE '2021-09-13' + day::INTEGER AS date,
    'Tesouro Prefixado' AS bond,
    make_date(2028 + bond::INTEGER, 1, 1) AS maturity,
    2.5::DOUBLE AS years_to_maturity,
    (10 + bond / 100)::DOUBLE AS yield,
    (9.9 + bond / 100)::DOUBLE AS buy_rate,
    (500 + day)::DOUBLE AS sell_price,
    'prefixado' AS bond_type,
    'LTN:' || (2028 + bond)::VARCHAR || '-01-01' AS bond_key,
    'tesouro_direto' AS source
FROM range(480) days(day), range(60) bonds(bond)
"""
BOND_DAYS = """
CREATE TABLE mart_treasury_bond_daily AS SELECT
    date AS trade_date, bond_key, 1000::INTEGER AS business_days, DATE '2021-09-13' AS first_quote_date
FROM mart_yield_curve
"""


def write_tables(directory: Path) -> None:
    """Publish the made-up rows and keep only the files that the test reads."""
    directory.mkdir(parents=True, exist_ok=True)
    with (
        tempfile.TemporaryDirectory(prefix="bond-days-") as temporary,
        duckdb.connect(config={"threads": 1}) as connection,
    ):
        release = Path(temporary)
        connection.execute(QUOTES)
        connection.execute(BOND_DAYS)
        target = LocalTarget(release)
        manifest = publish(connection, target, run_id=RUN, relation=lambda _layer, table: table)
        for entry in manifest["marts"]:
            if entry["name"] in TABLES:
                shutil.move(release / entry["path"], directory / f"{entry['name']}.parquet")


if __name__ == "__main__":
    write_tables(Path(sys.argv[1]))
