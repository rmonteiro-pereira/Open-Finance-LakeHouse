"""The tables that Python computes and the gold SQL marts read by name.

Some are reference tables built from rules alone. Others are calculated from silver, for the few marts that need them.
"""

from __future__ import annotations

import traceback
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import TYPE_CHECKING

import polars as pl

from ofl.bond_identity import bond_family_table
from ofl.copom_calendar import FIRST_TRADE_DATE, copom_meeting_table, load_copom_calendars
from ofl.copom_expectations import copom_expectation_tables
from ofl.futures_contract import di_expiry_table
from ofl.platform.logging import get_logger
from ofl.rate_futures_curve import rate_futures_tables
from ofl.treasury_curve import treasury_curve_tables

if TYPE_CHECKING:
    import duckdb

log = get_logger(__name__)

# The marts that read the tables of ofl/treasury_curve.py.
TREASURY_CURVE_MARTS = ("mart_treasury_curve_terms", "mart_treasury_bond_daily")

# The marts that read the tables of ofl/rate_futures_curve.py.
RATE_FUTURES_MARTS = ("mart_rate_futures_curve_terms", "mart_rate_futures_daily")

# The marts that read the tables of ofl/copom_expectations.py.
COPOM_EXPECTATION_MARTS = (
    "mart_copom_meeting_daily",
    "mart_copom_option_prices",
    "mart_copom_decision_eve",
)


def register_bond_families(con: duckdb.DuckDBPyConnection) -> None:
    """Expose the Tesouro Direto product -> Selic acronym mapping as ``dim_bond_family``."""
    con.register("dim_bond_family", bond_family_table().to_arrow())


DI_EXPIRY_DISAGREEMENTS = """
    SELECT
        registered.symbol,
        registered.expiration_date AS registered_expiry,
        computed.expiration_date AS computed_expiry
    FROM dim_instrument registered
    LEFT JOIN dim_di_expiry computed USING (symbol)
    WHERE registered.asset = 'DI1'
      AND registered.expiration_date IS NOT NULL
      AND registered.expiration_date IS DISTINCT FROM computed.expiration_date
    ORDER BY registered.symbol
"""


def register_di_expiries(con: duckdb.DuckDBPyConnection) -> None:
    """Expose the expiry of every DI1 contract code as ``dim_di_expiry``."""
    con.register("dim_di_expiry", di_expiry_table().to_arrow())


def warn_of_di_expiry_disagreements(con: duckdb.DuckDBPyConnection) -> None:
    """Log every DI1 contract whose registered expiry differs from the one computed from its code.

    A difference means the rule or the holiday calendar is wrong, and then so are the contracts missing from the register.
    This is not one of the ``CHECKS`` because those withhold the mart, and here the register's date, which the marts use, is still good.
    A register that cannot be read skips the comparison and leaves the build running.
    """
    import duckdb

    try:
        disagreements = con.execute(DI_EXPIRY_DISAGREEMENTS).to_arrow_table()
    except duckdb.Error as exc:
        log.warning("di_expiry_comparison_skipped", error=str(exc))
        return
    if disagreements.num_rows:
        log.warning(
            "di_expiry_disagrees_with_register",
            contracts=disagreements.num_rows,
            sample=disagreements.slice(0, 5).to_pylist(),
        )


def register_copom_meetings(con: duckdb.DuckDBPyConnection) -> None:
    """Expose the Copom meeting calendar as ``dim_copom_meeting``."""
    con.register("dim_copom_meeting", copom_meeting_table().to_arrow())


TESOURO_DIRETO_QUOTES = """
    SELECT date, bond, maturity, sell_rate
    FROM fact_treasury
    WHERE source = 'tesouro_direto'
      AND sell_rate IS NOT NULL
      AND maturity > date
"""


def register_treasury_curves(con: duckdb.DuckDBPyConnection) -> None:
    """Expose the Tesouro Direto curves as ``treasury_bond_day`` and ``treasury_curve_term``."""
    _register_calculation(
        con,
        name="treasury_curves",
        inputs={"quotes": TESOURO_DIRETO_QUOTES},
        compute=_treasury_curves_by_table,
        marts=TREASURY_CURVE_MARTS,
    )


def _treasury_curves_by_table(frames: Mapping[str, pl.DataFrame]) -> dict[str, pl.DataFrame]:
    tables = treasury_curve_tables(frames["quotes"])
    return {"treasury_bond_day": tables.bond_days, "treasury_curve_term": tables.term_days}


RATE_FUTURES_SETTLEMENTS = """
    SELECT
        date AS trade_date,
        symbol,
        settlement_rate AS rate,
        CAST(coalesce(contracts, 0) AS BIGINT) AS contracts_traded
    FROM fact_derivatives_quote
    WHERE settlement_rate IS NOT NULL
      AND (symbol LIKE 'DI1%' OR symbol LIKE 'DAP%')
"""


def register_rate_futures_curves(con: duckdb.DuckDBPyConnection) -> None:
    """Expose the DI1 and DAP curves as ``rate_futures_day`` and ``rate_futures_curve_term``."""
    _register_calculation(
        con,
        name="rate_futures_curves",
        inputs={"settlements": RATE_FUTURES_SETTLEMENTS},
        compute=_rate_futures_by_table,
        marts=RATE_FUTURES_MARTS,
    )


def _rate_futures_by_table(frames: Mapping[str, pl.DataFrame]) -> dict[str, pl.DataFrame]:
    tables = rate_futures_tables(frames["settlements"])
    return {
        "rate_futures_day": tables.contract_days,
        "rate_futures_curve_term": tables.term_days,
    }


# The decisions come from the SQL of their own mart, which no computed table can read because models run later.
COPOM_EXPECTATION_INPUTS = {
    "settlements": f"""
        SELECT
            date AS trade_date,
            symbol,
            settlement_rate AS rate,
            CAST(coalesce(contracts, 0) AS BIGINT) AS contracts_traded
        FROM fact_derivatives_quote
        WHERE symbol LIKE 'DI1%' AND settlement_rate IS NOT NULL AND date >= DATE '{FIRST_TRADE_DATE}'
    """,
    "options": f"""
        SELECT
            date AS trade_date,
            symbol,
            ref_price AS reference_price,
            CAST(coalesce(contracts, 0) AS BIGINT) AS contracts_traded
        FROM fact_derivatives_quote
        WHERE symbol LIKE 'CPM%' AND date >= DATE '{FIRST_TRADE_DATE}'
    """,
    "decisions": (Path(__file__).parent / "models" / "mart_copom_decisions.sql").read_text(encoding="utf-8"),
    "effective_rates": "SELECT date, value FROM fact_observation WHERE series_id = 'over'",
    "surveys": "SELECT date, published_date, meeting, median FROM fact_copom_expectation",
}

# Only the eves use Focus. Without it their own check withholds them, and the other two marts are still built.
NO_SURVEYS = pl.DataFrame(
    schema={
        "date": pl.Date,
        "published_date": pl.Date,
        "meeting": pl.String,
        "median": pl.Float64,
    }
)


def register_copom_expectations(con: duckdb.DuckDBPyConnection) -> None:
    """Expose ``copom_meeting_day``, ``copom_option_price`` and ``copom_decision_eve``.

    The DI1 contracts are read from silver and not from ``rate_futures_day``, so a mistake in the DAP contracts,
    which the Copom estimate does not use, cannot leave these marts out.
    """
    _register_calculation(
        con,
        name="copom_expectations",
        inputs=COPOM_EXPECTATION_INPUTS,
        optional={"surveys": NO_SURVEYS},
        compute=_copom_expectations_by_table,
        marts=COPOM_EXPECTATION_MARTS,
    )


def _copom_expectations_by_table(frames: Mapping[str, pl.DataFrame]) -> dict[str, pl.DataFrame]:
    tables = copom_expectation_tables(**frames, calendars=load_copom_calendars())
    return {
        "copom_meeting_day": tables.meeting_days,
        "copom_option_price": tables.option_prices,
        "copom_decision_eve": tables.decision_eves,
    }


def _register_calculation(
    con: duckdb.DuckDBPyConnection,
    *,
    name: str,
    inputs: Mapping[str, str],
    compute: Callable[[Mapping[str, pl.DataFrame]], dict[str, pl.DataFrame]],
    marts: tuple[str, ...],
    optional: Mapping[str, pl.DataFrame] | None = None,
) -> None:
    """Run the query of each input, compute tables from the results and expose each table under its name.

    Only the interest rate pages use these tables, so a failure here leaves out ``marts`` and not the whole build.
    Without the table of an input there is no upstream yet, which logs ``<name>_skipped``. Any other error, in the read or in
    the calculation, logs ``<name>_failed`` and raises the alert of a failed check, ``<name>_can_be_computed``.
    ``optional`` gives the rows to use for an input whose table does not exist, which logs ``<name>_input_missing``.

    Calculations run before every check. A failed check withholds its own mart but leaves the computed table in place,
    so each mart built on ``rate_futures_day`` must list the check of the settlements in its own ``CHECKS`` entry.
    """
    import duckdb

    from ofl.platform.metrics import record_gold_check_failure

    try:
        tables = compute(_read_inputs(con, name, inputs, optional or {}))
    except duckdb.CatalogException as exc:
        log.warning(f"{name}_skipped", error=str(exc))
        return
    except Exception as exc:  # noqa: BLE001 - whatever the mistake, the other marts must still be built
        # The JSON log keeps only the fields it is given, so the traceback goes in as text.
        log.error(f"{name}_failed", error=str(exc), traceback=traceback.format_exc())
        for mart in marts:
            record_gold_check_failure(mart, check=f"{name}_can_be_computed", violations=1)
        return
    for table, rows in tables.items():
        con.register(table, rows.to_arrow())


def _read_inputs(
    con: duckdb.DuckDBPyConnection,
    name: str,
    inputs: Mapping[str, str],
    optional: Mapping[str, pl.DataFrame],
) -> dict[str, pl.DataFrame]:
    """The rows of each input. A table that does not exist is an error unless the input is ``optional``."""
    import duckdb

    frames: dict[str, pl.DataFrame] = {}
    for key, query in inputs.items():
        try:
            frames[key] = con.execute(query).pl()
        except duckdb.CatalogException as exc:
            if key not in optional:
                raise
            log.warning(f"{name}_input_missing", input=key, error=str(exc))
            frames[key] = optional[key]
    return frames
