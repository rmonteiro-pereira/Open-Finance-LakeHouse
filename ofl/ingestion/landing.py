"""Bronze landing — write an extracted Polars frame to Delta with load metadata.

Bronze keeps raw-but-typed data, one Delta table per series under
``bronze/{fact}/{series_key}``. The silver lane (Spark) later unions these into
the conformed ``fact_observation`` and friends.
"""

from __future__ import annotations

import uuid
from datetime import date, datetime, timezone

import polars as pl

from ofl.platform.io import bronze_uri, delta_storage_options
from ofl.platform.logging import get_logger
from ofl.registry import Series

log = get_logger(__name__)


def _newest_stored_epoch(series: Series, landed: pl.DataFrame, *, whole_table: bool) -> float | None:
    """Latest observation *data* date of the table, as UTC epoch seconds (for freshness alerts).

    ``landed`` holds the newest date only when it replaced the ``whole_table``. A load of old days must not make
    the series look stale, so the table is read again from the newest landed date on.

    Freshness is asserted on the data date, not the run wall-clock, so weekends,
    holidays and monthly quiet periods on slow series don't read as "stale".
    """
    if "date" not in landed.columns:
        return None
    newest = landed["date"].max()
    if newest is None:
        return None
    if not whole_table:
        newest = read_bronze(series, ["date"], since=newest)["date"].max()
    return datetime(newest.year, newest.month, newest.day, tzinfo=timezone.utc).timestamp()


def read_bronze(series: Series, columns: list[str], *, since: date | None = None) -> pl.DataFrame | None:
    """Read ``columns`` of what is stored for ``series``, from the data date ``since`` on. None before its first landing."""
    from deltalake import DeltaTable

    uri = bronze_uri(series.fact, series.key)
    storage_options = delta_storage_options()
    if not DeltaTable.is_deltatable(uri, storage_options=storage_options):
        return None
    table = DeltaTable(uri, storage_options=storage_options)
    filters = [("date", ">=", since)] if since else None
    return pl.from_arrow(table.to_pyarrow_table(columns=columns, filters=filters))


def land_bronze(
    series: Series,
    df: pl.DataFrame,
    *,
    mode: str = "overwrite",
    predicate: str | None = None,
    run_failed: bool = False,
) -> dict:
    """Land ``df`` to the bronze Delta table for ``series`` with lineage columns.

    ``mode='overwrite'`` is safe here because the SGS extractor returns the full
    series each run (small data); switch to ``append`` + watermark for sources
    that support incremental pulls. With ``mode="overwrite"``, ``predicate``
    restricts replacement to matching rows using the Delta SQL predicate.
    ``run_failed`` says that the run fails after landing what it has, so its failure alert must stay.
    """
    from deltalake import write_deltalake  # heavy; only needed when actually writing

    load_id = uuid.uuid4().hex
    ingested_at = datetime.now(timezone.utc)

    enriched = df.with_columns(
        pl.lit(series.key).alias("series_id"),
        pl.lit(series.domain).alias("domain"),
        pl.lit(series.handler).alias("source"),
        pl.lit(ingested_at).alias("ingested_at"),
        pl.lit(load_id).alias("load_id"),
    )

    # Quality gate: enforce the contract before anything reaches storage. A breach
    # raises a per-series DQ metric (-> individual Alertmanager e-mail) and then
    # re-raises so the task FAILS and this series' bronze asset is withheld — bad
    # data never propagates to silver, and the other series are untouched.
    from ofl.quality.contracts import VALIDATOR_BY_FACT, ContractBreach

    validate = VALIDATOR_BY_FACT.get(series.fact)
    if validate:
        try:
            validate(enriched, max_value=series.max_value)
        except Exception as exc:  # noqa: BLE001 - any contract breach is a DQ failure
            from ofl.platform.metrics import record_dq_failure

            record_dq_failure(series, check=type(exc).__name__)
            log.warning("dq_violation", series=series.key, check=type(exc).__name__, error=str(exc))
            raise ContractBreach(f"{series.key}: {exc}") from exc

    uri = bronze_uri(series.fact, series.key)
    write_deltalake(
        uri,
        enriched.to_arrow(),
        mode=mode,
        predicate=predicate,
        **({"schema_mode": "merge"} if series.key == "reservas_internacionais" else {}),
        storage_options=delta_storage_options(),
    )
    log.info("bronze_landed", series=series.key, rows=enriched.height, uri=uri, load_id=load_id)

    # Healthy run: refresh per-series freshness (data date) and clear gauges.
    from ofl.platform.metrics import record_ingest_success

    whole_table = mode == "overwrite" and predicate is None
    last_obs_epoch = _newest_stored_epoch(series, enriched, whole_table=whole_table)
    record_ingest_success(series, last_obs_epoch=last_obs_epoch, run_failed=run_failed)
    return {"series": series.key, "rows": enriched.height, "load_id": load_id, "uri": uri}
