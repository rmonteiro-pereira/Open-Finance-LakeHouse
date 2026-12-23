"""DuckDB gold runner: read silver Delta from MinIO, run SQL marts, write gold Delta.

DuckDB's ``delta`` extension reads Delta; writes go back through delta-rs
(``deltalake.write_deltalake``) since the DuckDB Delta writer is read-only.
"""

from __future__ import annotations

import traceback
from pathlib import Path
from typing import TYPE_CHECKING

from ofl.bond_identity import bond_family_table
from ofl.config import get_settings
from ofl.copom_calendar import copom_meeting_table
from ofl.futures_contract import di_expiry_table
from ofl.platform.io import delta_storage_options, gold_uri, silver_uri
from ofl.platform.logging import get_logger
from ofl.treasury_curve import treasury_curve_tables

if TYPE_CHECKING:
    import duckdb

log = get_logger(__name__)

MODELS_DIR = Path(__file__).parent / "models"
CHECKS_DIR = Path(__file__).parent / "checks"

# Marts are independent (no inter-mart refs), with one deliberate exception:
# `mart_di_curve_slope` reads `mart_di_curve_points`, so the tenor grid and its
# interpolation are defined in exactly one place. `execute_models` registers each
# computed mart back into the connection under its own name, in list order — so
# order matters only for that one edge. Most marts read `fact_observation`;
# `mart_yield_curve` reads `fact_treasury`; the DI-curve marts read the
# derivatives facts. The marts in `TREASURY_CURVE_MARTS` read tables that Python
# computes from `fact_treasury` before any model runs (see `register_treasury_curves`).
MODELS = [
    "mart_real_interest",
    "mart_inflation_panel",
    "mart_fx",
    "mart_macro_dashboard",
    "mart_yield_curve",
    "mart_bond_secondary_daily",
    "mart_treasury_flow_daily",
    "mart_equity_daily",
    "mart_futures_curve",
    "mart_open_interest",
    "mart_di_curve_points",
    "mart_di_curve_slope",
    "mart_copom_decisions",
    "mart_treasury_curve_terms",
    "mart_treasury_bond_daily",
]

# Post-build data checks — the dbt-singular convention without dbt: each file in
# `checks/` is a SELECT returning *violating rows*; an empty result is a pass.
# Keyed by the mart whose build triggers them; they run in the same connection,
# between compute and write, so a violating build never overwrites the last good
# published mart. A violation also fails the whole gold run, and with it the
# publication, except for the marts in SELF_WITHHELD_MARTS.
CHECKS: dict[str, list[str]] = {
    "mart_macro_dashboard": ["assert_macro_panel_has_no_month_gaps"],
    "mart_real_interest": ["assert_real_interest_ipca_recomputes"],
    "mart_di_curve_points": ["assert_di_curve_points_are_bracketed"],
    "mart_copom_decisions": ["assert_copom_decisions_are_complete"],
    "mart_treasury_curve_terms": [
        "assert_treasury_bonds_are_tesouro_direto_quotes",
        "assert_treasury_curve_terms_are_bracketed",
    ],
    "mart_treasury_bond_daily": [
        "assert_treasury_bonds_are_tesouro_direto_quotes",
        "assert_treasury_bond_daily_has_one_row_per_bond_and_day",
    ],
}

# The marts that read the tables of ofl/treasury_curve.py.
TREASURY_CURVE_MARTS = ("mart_treasury_curve_terms", "mart_treasury_bond_daily")

# Marts whose failed check holds back only themselves: the stored version stays, the alert metric
# is sent, and the other marts are still built and published. They feed only the interest rate
# pages, which can show the previous version, so a mistake in them must not stop the whole site.
SELF_WITHHELD_MARTS = frozenset({"mart_copom_decisions", *TREASURY_CURVE_MARTS})


class GoldCheckError(RuntimeError):
    """A post-build data check returned violating rows; the mart must not be written."""

# Silver tables each mart depends on — used to skip marts whose inputs aren't ready.
# `mart_bond_secondary_daily` reads `fact_bond_trade` and `mart_treasury_flow_daily` reads
# `fact_treasury_flow`; `mart_equity_daily` reads `fact_security_price`; the derivatives marts read
# `fact_derivatives_quote` / `fact_open_interest` joined to `dim_instrument`.
# `dim_bond_family` is not a silver table: it comes from ofl/bond_identity.py (see register_bond_families).
# `dim_di_expiry` is not one either: it comes from ofl/futures_contract.py (see register_di_expiries).
# `dim_copom_meeting` is not one either: it comes from ofl/copom_calendar.py (see register_copom_meetings).
# `treasury_bond_day` and `treasury_curve_term` are computed from `fact_treasury` in ofl/treasury_curve.py
# (see register_treasury_curves).
_SILVER_TABLES = [
    "fact_observation",
    "dim_series",
    "fact_treasury",
    "fact_treasury_flow",
    "fact_bond_trade",
    "fact_security_price",
    "fact_open_interest",
    "fact_derivatives_quote",
    "dim_instrument",
]


def _model_sql(name: str) -> str:
    return (MODELS_DIR / f"{name}.sql").read_text(encoding="utf-8")


def _check_sql(name: str) -> str:
    return (CHECKS_DIR / f"{name}.sql").read_text(encoding="utf-8")


def run_checks(con: "duckdb.DuckDBPyConnection", model: str) -> None:
    """Run ``model``'s post-build checks; raise :class:`GoldCheckError` on violation.

    Each check queries the just-computed mart (registered on ``con`` under the
    model's name) and/or the silver views. Any returned row is a violation: it is
    logged with a sample, pushed as a DQ metric (same Alertmanager path as the
    bronze gate), and raised. What the error stops is decided in :func:`execute_models`.
    """
    from ofl.platform.metrics import record_gold_check_failure, record_gold_checks_passed

    checks = CHECKS.get(model, [])
    for check in checks:
        violations = con.execute(_check_sql(check)).to_arrow_table()
        if violations.num_rows:
            record_gold_check_failure(model, check=check, violations=violations.num_rows)
            log.error(
                "gold_check_failed",
                model=model,
                check=check,
                violations=violations.num_rows,
                sample=violations.slice(0, 5).to_pylist(),
            )
            raise GoldCheckError(
                f"gold check '{check}' failed for {model}: "
                f"{violations.num_rows} violating row(s)"
            )
        log.info("gold_check_passed", model=model, check=check)
    if checks:
        record_gold_checks_passed(model)


def configure_minio(con: "duckdb.DuckDBPyConnection") -> None:
    s = get_settings()
    # In the cluster image the `httpfs`/`delta` extensions are pre-baked into an
    # offline directory (pods have no egress). Point DuckDB at it so INSTALL is a
    # local no-op and LOAD never touches the network. Falls back to online install
    # when the env var is unset (local dev).
    import os

    ext_dir = os.environ.get("DUCKDB_EXTENSION_DIRECTORY")
    if ext_dir:
        con.execute(f"SET extension_directory='{ext_dir}'")
    con.execute("INSTALL httpfs; LOAD httpfs; INSTALL delta; LOAD delta;")
    endpoint = s.minio_endpoint.split("://", 1)[-1]
    use_ssl = "true" if s.minio_endpoint.startswith("https") else "false"
    # The `delta` extension (delta_scan) is backed by delta-kernel-rs / object_store
    # and reads credentials from DuckDB's *secret manager* — it ignores the legacy
    # `SET s3_*` session variables. Without an explicit S3 secret it falls through to
    # the AWS default credential chain and hangs on the EC2 instance-metadata endpoint
    # (169.254.169.254) inside the cluster. Register the secret so delta_scan binds to
    # MinIO with static creds. (`SET s3_*` is kept for plain httpfs read_parquet paths.)
    con.execute(
        f"""
        CREATE OR REPLACE SECRET minio (
            TYPE S3,
            KEY_ID '{s.minio_user}',
            SECRET '{s.minio_password}',
            ENDPOINT '{endpoint}',
            URL_STYLE 'path',
            USE_SSL {use_ssl},
            REGION '{s.aws_region}'
        )
        """
    )
    con.execute("SET s3_url_style='path'")
    con.execute(f"SET s3_endpoint='{endpoint}'")
    con.execute(f"SET s3_access_key_id='{s.minio_user}'")
    con.execute(f"SET s3_secret_access_key='{s.minio_password}'")
    con.execute(f"SET s3_use_ssl={use_ssl}")


def register_bond_families(con: "duckdb.DuckDBPyConnection") -> None:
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


def register_copom_meetings(con: "duckdb.DuckDBPyConnection") -> None:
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
    """Compute the Tesouro Direto curves and expose them as ``treasury_bond_day`` and ``treasury_curve_term``.

    Only the interest rate pages use them, so a failure here leaves out their two marts and not the whole build.
    Quotes that cannot be read count as a missing upstream. Any error in the calculation raises the alert of a
    failed check.
    """
    import duckdb

    from ofl.platform.metrics import record_gold_check_failure

    try:
        quotes = con.execute(TESOURO_DIRETO_QUOTES).pl()
    except duckdb.Error as exc:
        log.warning("treasury_curves_skipped", error=str(exc))
        return
    try:
        tables = treasury_curve_tables(quotes)
    except Exception as exc:  # noqa: BLE001 - whatever the mistake, the other marts must still be built
        # The JSON log keeps only the fields it is given, so the traceback goes in as text.
        log.error("treasury_curves_failed", error=str(exc), traceback=traceback.format_exc())
        for mart in TREASURY_CURVE_MARTS:
            record_gold_check_failure(mart, check="treasury_curves_can_be_computed", violations=1)
        return
    con.register("treasury_bond_day", tables.bond_days.to_arrow())
    con.register("treasury_curve_term", tables.term_days.to_arrow())


def register_silver(con: "duckdb.DuckDBPyConnection") -> None:
    """Expose silver Delta tables as DuckDB views the SQL models reference by name.

    Tables that don't exist yet (e.g. ``fact_treasury`` before any Tesouro load)
    are skipped — marts that need them are skipped downstream, not failed.
    """
    for table in _SILVER_TABLES:
        try:
            con.execute(
                f"CREATE OR REPLACE VIEW {table} AS SELECT * FROM delta_scan('{silver_uri(table)}')"
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("silver_table_unavailable", table=table, error=str(exc))


def execute_models(
    con: "duckdb.DuckDBPyConnection",
    *,
    write: bool = True,
    models: list[str] | None = None,
    skip_on_error: bool = False,
) -> dict[str, int]:
    """Run each mart against an already-prepared connection.

    With ``skip_on_error`` (used by the orchestrated ``run_gold``), a mart whose
    upstream isn't materialized is logged and skipped instead of failing the run.

    Each computed mart is registered back into ``con`` under its own name, then
    its ``CHECKS`` run *before* the write: a check violation always raises
    (``skip_on_error`` never swallows it — garbage output is a failure, not a
    missing upstream) and the previously published mart is left untouched.

    A mart in ``SELF_WITHHELD_MARTS`` is the exception: its violation is logged and
    the run goes on without it. It is also removed from ``con``, so a mart that reads
    it finds no table and is treated as one whose upstream is missing.
    """
    results: dict[str, int] = {}
    for name in models or MODELS:
        try:
            arrow = con.execute(_model_sql(name)).to_arrow_table()
        except Exception as exc:  # noqa: BLE001
            if not skip_on_error:
                raise
            log.warning("gold_model_skipped", model=name, error=str(exc))
            continue
        # Registered so checks — and the one mart-on-mart reader,
        # `mart_di_curve_slope` — can query the result by name.
        con.register(name, arrow)
        try:
            run_checks(con, name)
        except GoldCheckError as exc:
            if name not in SELF_WITHHELD_MARTS:
                raise
            con.unregister(name)
            log.error("gold_mart_withheld", model=name, error=str(exc))
            continue
        results[name] = arrow.num_rows
        if write:
            from deltalake import write_deltalake

            # Gold marts are full recomputes, so a new column replaces the stored schema with the run.
            write_deltalake(
                gold_uri(name),
                arrow,
                mode="overwrite",
                schema_mode="overwrite",
                storage_options=delta_storage_options(),
            )
        log.info("gold_model", model=name, rows=arrow.num_rows, written=write)
    return results


def run_gold(write: bool = True) -> dict[str, int]:
    import duckdb

    con = duckdb.connect()
    configure_minio(con)
    register_silver(con)
    register_bond_families(con)
    register_di_expiries(con)
    warn_of_di_expiry_disagreements(con)
    register_copom_meetings(con)
    register_treasury_curves(con)
    return execute_models(con, write=write, skip_on_error=True)
