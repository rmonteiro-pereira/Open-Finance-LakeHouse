"""Bronze landing — write an extracted Polars frame to Delta with load metadata.

Bronze keeps raw-but-typed data, one Delta table per series under
``bronze/{fact}/{series_key}``. The silver lane (Spark) later unions these into
the conformed ``fact_observation`` and friends.
"""

from __future__ import annotations

import uuid
from datetime import date, datetime, timezone
from typing import TYPE_CHECKING, Literal

import polars as pl

from ofl.copom_calendar import expected_back_by
from ofl.ingestion.stored_days import (
    log_days_taken_back,
    report_days_not_sent,
    settle,
    warn_of_wrong_withdrawals,
)
from ofl.platform.io import bronze_uri, delta_storage_options
from ofl.platform.logging import get_logger
from ofl.registry import Series
from ofl.withdrawn_days import load_withdrawals

if TYPE_CHECKING:
    from deltalake import DeltaTable

log = get_logger(__name__)


Mode = Literal["overwrite", "append", "replace"]


def _newest_stored_date(series: Series, written: pl.DataFrame, *, whole_table: bool) -> date | None:
    """Latest observation *data* date of the table (for freshness alerts).

    ``written`` holds the newest date only when it is the ``whole_table``. A load of old days must not make
    the series look stale, so the table is read again from the newest written date on.

    Freshness is asserted on the data date, not the run wall-clock, so weekends,
    holidays and monthly quiet periods on slow series don't read as "stale".
    """
    if "date" not in written.columns:
        return None
    newest = written["date"].max()
    if not whole_table:
        stored = read_bronze(series, ["date"], since=newest)
        newest = None if stored is None else stored["date"].max()
    if newest is None:
        return None
    return date(newest.year, newest.month, newest.day)


def _open_bronze(series: Series) -> DeltaTable | None:
    """The bronze table of ``series``, or None before its first landing."""
    from deltalake import DeltaTable

    uri = bronze_uri(series.fact, series.key)
    storage_options = delta_storage_options()
    if not DeltaTable.is_deltatable(uri, storage_options=storage_options):
        return None
    return DeltaTable(uri, storage_options=storage_options)


def read_bronze(series: Series, columns: list[str], *, since: date | None = None) -> pl.DataFrame | None:
    """Read ``columns`` of what is stored for ``series``, from the data date ``since`` on. None before its first landing."""
    table = _open_bronze(series)
    if table is None:
        return None
    filters = [("date", ">=", since)] if since else None
    return pl.from_arrow(table.to_pyarrow_table(columns=columns, filters=filters))


def _rows_to_replace(table: DeltaTable, predicate: str | None) -> pl.DataFrame:
    """The stored rows that an overwrite with ``predicate`` would erase."""
    if predicate is None:
        return pl.from_arrow(table.to_pyarrow_table())
    import pyarrow as pa
    from deltalake import QueryBuilder

    # Delta's own engine reads the predicate, so these are exactly the rows that the write replaces.
    query = QueryBuilder().register("stored", table).execute(f"SELECT * FROM stored WHERE {predicate}")
    # Newer versions of polars read the engine's own table type as one column, so it goes through pyarrow.
    return pl.from_arrow(pa.table(query.read_all()))


def _check_contract(series: Series, answer: pl.DataFrame) -> None:
    """Enforce the contract before anything reaches storage.

    A breach raises a per-series DQ metric (-> individual Alertmanager e-mail) and then re-raises so the task
    FAILS and this series' bronze asset is withheld: bad data never propagates to silver, and the other series are
    untouched. Only the answer is checked. The rows kept from before passed when they came, and a rule that became
    stricter since must not fail every later run.
    """
    from ofl.quality.contracts import VALIDATOR_BY_FACT, ContractBreach

    validate = VALIDATOR_BY_FACT.get(series.fact)
    if validate is None:
        return
    try:
        validate(answer, max_value=series.max_value)
    except Exception as exc:  # noqa: BLE001 - any contract breach is a DQ failure
        from ofl.platform.metrics import record_dq_failure

        record_dq_failure(series, check=type(exc).__name__)
        log.warning("dq_violation", series=series.key, check=type(exc).__name__, error=str(exc))
        raise ContractBreach(f"{series.key}: {exc}") from exc


def land_bronze(
    series: Series,
    df: pl.DataFrame,
    *,
    mode: Mode = "overwrite",
    predicate: str | None = None,
    run_failed: bool = False,
) -> dict:
    """Land ``df`` to the bronze Delta table for ``series`` with lineage columns.

    ``overwrite`` is for a collector that asks for a whole history. The days that came replace the stored ones, and a
    complete stored day that did not come, or came incomplete, stays and is reported (see :mod:`ofl.ingestion.stored_days`).
    ``predicate`` is the Delta SQL for the dates that were asked for: the rows outside it are neither touched nor reported.
    ``append`` adds rows and touches no other. ``replace`` drops the stored rows without comparing them, within the
    ``predicate`` when there is one: for a snapshot, a rebuild, or files that each hold the whole of their day.
    An empty answer erases nothing in any mode.

    ``run_failed`` says that the run fails after landing what it has, so its failure alert must stay.
    """
    from ofl.platform.metrics import record_ingest_success, start_of_day_epoch

    withdrawals = [withdrawal for withdrawal in load_withdrawals() if withdrawal.series == series.key]
    load_id = uuid.uuid4().hex
    answer = df.with_columns(
        pl.lit(series.key).alias("series_id"),
        pl.lit(series.domain).alias("domain"),
        pl.lit(series.handler).alias("source"),
        pl.lit(datetime.now(timezone.utc)).alias("ingested_at"),
        pl.lit(load_id).alias("load_id"),
    )
    _check_contract(series, answer)

    table = None if mode == "append" else _open_bronze(series)
    stored = answer.clear()
    if table is not None and (mode == "overwrite" or answer.is_empty()):
        stored = _rows_to_replace(table, predicate)
    warn_of_wrong_withdrawals(series, stored, answer, withdrawals)
    nothing_came = answer.is_empty() and mode != "append"
    settled = settle(stored, answer, series, withdrawals)

    uri = bronze_uri(series.fact, series.key)
    result = {"series": series.key, "rows": settled.to_store.height, "load_id": load_id, "uri": uri}
    written = settled.to_store
    if nothing_came:
        log.warning("bronze_empty_answer", series=series.key, uri=uri)
        result |= {"skipped": True, "reason": "empty_answer"}
    else:
        if not settled.kept.is_empty():
            written = pl.concat([settled.to_store, settled.kept], how="diagonal_relaxed")
        _write(table if table is not None else uri, written, mode=mode, predicate=predicate)
        log.info("bronze_landed", **result, kept_rows=settled.kept.height)
        log_days_taken_back(series, settled.taken_back)

    # Healthy run: refresh per-series freshness (data date) and clear gauges.
    whole_table = mode != "append" and predicate is None and not nothing_came
    last_date = _newest_stored_date(series, written, whole_table=whole_table)
    record_ingest_success(
        series,
        last_obs_epoch=start_of_day_epoch(last_date) if last_date else None,
        expected_back_by=expected_back_by(series, last_date),
        run_failed=run_failed,
    )
    if mode != "append":
        report_days_not_sent(series, settled.kept)
    return result


def _write(target: DeltaTable | str, rows: pl.DataFrame, *, mode: Mode, predicate: str | None) -> None:
    """Commit ``rows`` in one Delta version, so a failure half way leaves the table as it was.

    ``target`` is the table that was read, when there is one: Delta then refuses the commit if another run replaced
    the same rows meanwhile.
    """
    from deltalake import write_deltalake  # heavy; only needed when actually writing

    write_deltalake(
        target,
        rows.to_arrow(),
        mode="append" if mode == "append" else "overwrite",
        predicate=predicate,
        # A column that only the old rows or only the new ones have must stay.
        schema_mode="merge" if mode == "overwrite" else None,
        storage_options=delta_storage_options(),
    )
