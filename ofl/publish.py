"""Publish a public, versioned snapshot of the lakehouse.

The lakehouse sits on a private cluster that accepts no inbound traffic. Instead of
opening it, the pipeline pushes outward: after each gold run this module copies what
may be shown in public to an object store that a website (or anyone) reads over HTTPS.
The site is then one consumer of a data product, and keeps serving the last snapshot
when the cluster is down or busy.

Layout written to the target::

    snapshots/<run_id>/manifest.json            what this snapshot holds, with checksums
    snapshots/<run_id>/catalog.json             the series catalogue, from the registry
    snapshots/<run_id>/marts/<mart>.parquet     one file per published gold mart
    snapshots/<run_id>/series/observations.parquet   open single-value series, long format
    index.json                                  the snapshots kept, newest first
    latest.json                                 pointer to the newest snapshot (written last)

Parquet rather than Delta: a browser can query Parquet over HTTP range requests
(DuckDB-WASM), and a snapshot is immutable anyway.

**Licence tiers.** Every series carries ``redistribution`` in the registry (``open``,
``derived`` or ``private``). A mart takes the most restrictive tier among the series
that feed it (``MART_INPUTS``): ``private`` marts are never written (except a site slice, below),
``derived`` marts are listed but not uploaded and flagged ``download: false``, ``open`` marts are
offered for download. Raw observations are exported for ``open`` series only.

**Site slices.** A private mart may release one source's rows and a fixed set of columns for the
site to show (``SITE_SLICES``), in more than one file when the site reads them in more than one order. The slice is uploaded so the site can read it, but the manifest
lists it as ``derived`` with ``download: false``, so the API does not offer it as a download. The
file itself can still be read by anyone who knows its path in the public bucket.
Today this covers the Tesouro Direto quotes and the daily B3 COTAHIST prices, which the owner publishes as non-commercial
use. The slices with the curves of B3's DI1 and DAP futures, and those computed from B3's futures and options for the Copom page,
are ready and wait in ``UNRELEASED_MARTS``. The address that anyone can read must refuse the files with B3's data
(``SCREEN_ONLY_SLICES``); ``tools/check_private_slices.py`` checks it.

The target is a bucket (``OFL_PUBLISH_BUCKET``, optional ``OFL_PUBLISH_PREFIX``). By default
it lives on the lakehouse's own object store, served read-only by the deployment; set
``OFL_PUBLISH_ENDPOINT``, ``OFL_PUBLISH_ACCESS_KEY`` and ``OFL_PUBLISH_SECRET_KEY`` to push
to another S3-compatible store instead. ``OFL_PUBLISH_DIR`` selects a local folder (tests
and dry runs).
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, NamedTuple, Protocol

from ofl.attribution import attribution
from ofl.platform.io import gold_uri, silver_uri
from ofl.platform.logging import get_logger
from ofl.registry import REDISTRIBUTION_TIERS, Registry, load_registry
from ofl.transform.gold.runner import MODELS

if TYPE_CHECKING:
    import duckdb

log = get_logger(__name__)

SCHEMA_VERSION = 1

# The largest published bond history has fewer than 8192 rows, so a bond spans at most two groups.
TREASURY_ROW_GROUP_SIZE = 8192


class RowLayout(NamedTuple):
    """The order of a mart's rows and the size of its row groups, chosen for how the site reads it."""

    order: str
    row_group_size: int


# A bond page reads the whole history of one bond. The page of a day reads every bond of one trade date.
# Files without a layout keep the order and the groups that the writer gives them.
ROW_LAYOUTS: dict[str, RowLayout] = {
    "mart_yield_curve": RowLayout("bond_key, date", TREASURY_ROW_GROUP_SIZE),
    "mart_yield_curve_by_day": RowLayout("date, bond_key", TREASURY_ROW_GROUP_SIZE),
    "mart_treasury_flow_daily": RowLayout("bond_key, date", TREASURY_ROW_GROUP_SIZE),
    "mart_treasury_bond_daily": RowLayout("trade_date, bond_key", TREASURY_ROW_GROUP_SIZE),
    "mart_treasury_curve_terms": RowLayout("trade_date, term_years", TREASURY_ROW_GROUP_SIZE),
    "mart_copom_decisions": RowLayout("meeting_date", TREASURY_ROW_GROUP_SIZE),
    "mart_copom_survey": RowLayout("survey_date, meeting", TREASURY_ROW_GROUP_SIZE),
    "mart_copom_meeting_daily": RowLayout("trade_date, meeting", TREASURY_ROW_GROUP_SIZE),
    "mart_copom_option_prices": RowLayout("trade_date, meeting, change", TREASURY_ROW_GROUP_SIZE),
    "mart_copom_decision_eve": RowLayout("trade_date, meeting", TREASURY_ROW_GROUP_SIZE),
    "mart_rate_futures_curve_terms": RowLayout("trade_date, term_years", TREASURY_ROW_GROUP_SIZE),
    "mart_rate_futures_daily": RowLayout("trade_date, symbol", TREASURY_ROW_GROUP_SIZE),
}

# The series each mart is computed from. It decides the mart's licence tier, so a mart
# missing here is not published at all (and a test fails until it is declared).
MART_INPUTS: dict[str, tuple[str, ...]] = {
    "mart_real_interest": ("ipca", "selic_meta"),
    "mart_inflation_panel": ("ipca", "ipca_15", "inpc", "igp_m", "igp_di", "igp_10"),
    "mart_fx": ("usd_brl", "eur_brl"),
    "mart_macro_dashboard": ("selic_meta", "ipca", "usd_brl", "divida_pib"),
    # The full curve stays private; only Tesouro Direto rows are released as a site slice.
    "mart_yield_curve": ("tesouro_direto", "anbima"),
    # Tesouro Transparente is ODbL, so the flows are open; the central bank's trades wait for a licence check.
    "mart_treasury_flow_daily": ("tesouro_buybacks", "tesouro_sales"),
    "mart_bond_secondary_daily": ("bacen_demab_trades",),
    "mart_equity_daily": (
        "yahoo_etf",
        "yahoo_commodity",
        "yahoo_currency",
        "yahoo_global",
        "b3",
        "b3_cotahist",
    ),
    "mart_futures_curve": ("b3_deriv_quotes", "b3_oi", "b3_instruments"),
    "mart_open_interest": ("b3_oi",),
    "mart_di_curve_points": ("b3_deriv_quotes", "b3_oi", "b3_instruments"),
    "mart_di_curve_slope": ("b3_deriv_quotes", "b3_oi", "b3_instruments"),
    "mart_copom_decisions": ("selic_meta",),
    # Unlike mart_yield_curve, these take no ANBIMA row; a gold check withholds them if one enters.
    "mart_treasury_curve_terms": ("tesouro_direto",),
    "mart_treasury_bond_daily": ("tesouro_direto",),
    # The expiry comes from the contract code, so B3's register is not an input.
    "mart_rate_futures_curve_terms": ("b3_deriv_quotes",),
    "mart_rate_futures_daily": ("b3_deriv_quotes",),
    "mart_copom_survey": ("focus_selic_por_reuniao",),
    "mart_copom_meeting_daily": ("b3_deriv_quotes", "selic_meta", "over"),
    "mart_copom_option_prices": ("b3_deriv_quotes",),
    "mart_copom_decision_eve": ("b3_deriv_quotes", "selic_meta", "over", "focus_selic_por_reuniao"),
}

# Marts that no page of the site shows yet, whether their licence allows publication or not.
# The snapshot does not mention them at all, because the site also lists the marts a snapshot skipped.
# A mart computed from B3's derivatives leaves this set only after tools/check_private_slices.py has shown that the public
# address refuses its file: from then on the publisher uploads it.
UNRELEASED_MARTS = frozenset(
    {
        "mart_rate_futures_curve_terms",
        "mart_rate_futures_daily",
        "mart_copom_meeting_daily",
        "mart_copom_option_prices",
        "mart_copom_decision_eve",
    }
)


class SiteSlice(NamedTuple):
    """The rows of one source and the columns the site may show from an otherwise private mart."""

    mart: str
    source: str
    columns: tuple[str, ...]
    # False for a mart without a column to tell the rows of its sources apart. It may then be built only from this source and `open_inputs`.
    has_source_column: bool = True
    # Open series that the mart also reads. They are credited beside the source.
    open_inputs: tuple[str, ...] = ()


# Owner's decision of 16 Dec 2026: the Cruzeiro site shows B3's official daily prices as
# non-commercial distribution. Yahoo rows and the computed columns of the mart stay private.
# The keys are the names of the published files. A slice that keeps the name of its mart came first.
_TREASURY_QUOTES = SiteSlice(
    mart="mart_yield_curve",
    source="tesouro_direto",
    columns=(
        "date",
        "bond",
        "maturity",
        "years_to_maturity",
        "yield",
        "buy_rate",
        "sell_price",
        "bond_type",
        "bond_key",
        "source",
    ),
)
SITE_SLICES: dict[str, SiteSlice] = {
    "mart_yield_curve": _TREASURY_QUOTES,
    # The same rows in the order of their days, so that one day is in one or two row groups.
    "mart_yield_curve_by_day": _TREASURY_QUOTES,
    "mart_equity_daily": SiteSlice(
        mart="mart_equity_daily",
        source="b3_cotahist",
        columns=("symbol", "date", "open", "high", "low", "close", "volume"),
    ),
    # Owner's decision of 22 Dec 2026: the same non-commercial use covers B3's interest rate futures and what is
    # computed from them, for the screen alone.
    "mart_rate_futures_curve_terms": SiteSlice(
        mart="mart_rate_futures_curve_terms",
        source="b3_deriv_quotes",
        columns=(
            "trade_date",
            "term_years",
            "term_date",
            "nominal_rate",
            "real_rate",
            "implied_inflation",
        ),
        has_source_column=False,
    ),
    "mart_rate_futures_daily": SiteSlice(
        mart="mart_rate_futures_daily",
        source="b3_deriv_quotes",
        columns=(
            "trade_date",
            "symbol",
            "expiry",
            "rate",
            "contracts_traded",
            "drawn_on_curve",
            "implied_inflation",
            "forward_rate",
        ),
        has_source_column=False,
    ),
    "mart_copom_meeting_daily": SiteSlice(
        mart="mart_copom_meeting_daily",
        source="b3_deriv_quotes",
        columns=(
            "trade_date",
            "meeting",
            "meeting_date",
            "di_rate",
            "di_missing",
            "largest_fit_error",
            "cut",
            "keep",
            "hike",
            "total",
            "contracts_traded",
            "chance_missing",
        ),
        has_source_column=False,
        open_inputs=("selic_meta", "over"),
    ),
    "mart_copom_option_prices": SiteSlice(
        mart="mart_copom_option_prices",
        source="b3_deriv_quotes",
        columns=("trade_date", "meeting", "change", "price"),
        has_source_column=False,
    ),
    "mart_copom_decision_eve": SiteSlice(
        mart="mart_copom_decision_eve",
        source="b3_deriv_quotes",
        columns=("meeting", "trade_date", "chance", "chance_missing"),
        has_source_column=False,
        open_inputs=("selic_meta", "over", "focus_selic_por_reuniao"),
    ),
}

# B3's data may be shown on the site and not redistributed, so the address that anyone can read must refuse these files.
_B3_SOURCES = ("b3_cotahist", "b3_deriv_quotes")
SCREEN_ONLY_SLICES = tuple(name for name, item in SITE_SLICES.items() if item.source in _B3_SOURCES)

# The column that says how recent a mart is, in order of preference.
_DATE_COLUMNS = ("date", "trade_date", "month", "survey_date", "meeting_date")

_IMMUTABLE = "public, max-age=31536000, immutable"
_POINTER = "public, max-age=60"


class PublishError(RuntimeError):
    """Nothing publishable was produced; the previous snapshot stays the latest."""


class Target(Protocol):
    def read(self, key: str) -> bytes | None: ...
    def write(self, key: str, data: bytes, content_type: str, cache_control: str) -> None: ...
    def list(self, prefix: str) -> list[str]: ...
    def delete(self, keys: list[str]) -> None: ...


class LocalTarget:
    def __init__(self, root: Path | str):
        self.root = Path(root)

    def read(self, key: str) -> bytes | None:
        path = self.root / key
        return path.read_bytes() if path.exists() else None

    def write(self, key: str, data: bytes, content_type: str, cache_control: str) -> None:
        path = self.root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)

    def list(self, prefix: str) -> list[str]:
        base = self.root / prefix
        if not base.exists():
            return []
        return sorted(p.relative_to(self.root).as_posix() for p in base.rglob("*") if p.is_file())

    def delete(self, keys: list[str]) -> None:
        for key in keys:
            (self.root / key).unlink(missing_ok=True)


class S3Target:
    """A bucket on any S3-compatible store."""

    def __init__(
        self, bucket: str, *, endpoint: str, access_key: str, secret_key: str, prefix: str = ""
    ):
        import boto3
        from botocore.exceptions import ClientError

        self._missing = ClientError
        self.bucket = bucket
        self.prefix = prefix.strip("/")
        self.s3 = boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            region_name=os.getenv("OFL_PUBLISH_REGION", "auto"),
        )

    def _key(self, key: str) -> str:
        return f"{self.prefix}/{key}" if self.prefix else key

    def read(self, key: str) -> bytes | None:
        try:
            return self.s3.get_object(Bucket=self.bucket, Key=self._key(key))["Body"].read()
        except self._missing as exc:
            if exc.response["Error"]["Code"] in {"NoSuchKey", "404"}:
                return None
            raise

    def write(self, key: str, data: bytes, content_type: str, cache_control: str) -> None:
        self.s3.put_object(
            Bucket=self.bucket,
            Key=self._key(key),
            Body=data,
            ContentType=content_type,
            CacheControl=cache_control,
        )

    def list(self, prefix: str) -> list[str]:
        strip = len(self.prefix) + 1 if self.prefix else 0
        keys: list[str] = []
        pages = self.s3.get_paginator("list_objects_v2").paginate(
            Bucket=self.bucket, Prefix=self._key(prefix)
        )
        for page in pages:
            keys += [obj["Key"][strip:] for obj in page.get("Contents", [])]
        return keys

    def delete(self, keys: list[str]) -> None:
        for start in range(0, len(keys), 1000):
            batch = [{"Key": self._key(k)} for k in keys[start : start + 1000]]
            self.s3.delete_objects(Bucket=self.bucket, Delete={"Objects": batch})


def default_target() -> Target:
    """``OFL_PUBLISH_DIR`` selects a local folder; otherwise the ``OFL_PUBLISH_BUCKET`` bucket."""
    local = os.getenv("OFL_PUBLISH_DIR")
    if local:
        return LocalTarget(local)
    bucket = os.getenv("OFL_PUBLISH_BUCKET")
    if not bucket:
        raise PublishError("no publish target: set OFL_PUBLISH_DIR or OFL_PUBLISH_BUCKET")
    # With only the bucket named, the target is a bucket on the lakehouse's own store.
    from ofl.config import get_settings

    lake = get_settings()
    return S3Target(
        bucket,
        endpoint=os.getenv("OFL_PUBLISH_ENDPOINT") or lake.minio_endpoint,
        access_key=os.getenv("OFL_PUBLISH_ACCESS_KEY") or lake.minio_user,
        secret_key=os.getenv("OFL_PUBLISH_SECRET_KEY") or lake.minio_password,
        prefix=os.getenv("OFL_PUBLISH_PREFIX", ""),
    )


def mart_tier(mart: str, registry: Registry) -> str:
    """Most restrictive tier among the mart's inputs; undeclared or unknown is private."""
    inputs = MART_INPUTS.get(mart)
    if not inputs or any(key not in registry.series for key in inputs):
        return "private"
    tiers = [registry.series[key].redistribution or "private" for key in inputs]
    return max(tiers, key=REDISTRIBUTION_TIERS.index)


def _lake_relation(layer: str, table: str) -> str:
    uri = gold_uri(table) if layer == "gold" else silver_uri(table)
    return f"delta_scan('{uri}')"


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _credits(registry: Registry, inputs) -> dict:
    return {key: attribution(registry.series[key].handler, key).model_dump() for key in inputs}


def _write_parquet(con: duckdb.DuckDBPyConnection, select: str, path: Path, credits: dict) -> dict:
    """Run ``select`` into a Parquet file and describe what landed."""
    layout = ROW_LAYOUTS.get(path.stem)
    row_groups = ""
    if layout:
        select = f"SELECT * FROM ({select}) ORDER BY {layout.order}"
        row_groups = f", ROW_GROUP_SIZE {layout.row_group_size}"
    credit_json = json.dumps(credits, ensure_ascii=False).replace("'", "''")
    con.execute(
        f"COPY ({select}) TO '{path.as_posix()}' "
        f"(FORMAT PARQUET, COMPRESSION ZSTD, KV_METADATA {{attribution: '{credit_json}'}}{row_groups})"
    )
    scan = f"read_parquet('{path.as_posix()}')"
    columns = [
        {"name": row[0], "type": row[1]}
        for row in con.execute(f"DESCRIBE SELECT * FROM {scan}").fetchall()
    ]
    info = {
        "rows": con.execute(f"SELECT count(*) FROM {scan}").fetchone()[0],
        "bytes": path.stat().st_size,
        "sha256": _sha256(path),
        "columns": columns,
    }
    names = {c["name"] for c in columns}
    date_column = next((c for c in _DATE_COLUMNS if c in names), None)
    if date_column and info["rows"]:
        low, high = con.execute(
            f"SELECT min({date_column})::VARCHAR, max({date_column})::VARCHAR FROM {scan}"
        ).fetchone()
        info |= {"date_column": date_column, "min_date": low, "max_date": high}
    return info


def _has_only_inputs(site_slice: SiteSlice, inputs: tuple[str, ...], registry: Registry) -> bool:
    """Whether a mart is built from exactly these series, and all but the source of its slice are open."""
    if set(MART_INPUTS[site_slice.mart]) != set(inputs):
        return False
    return all(registry.series[key].redistribution == "open" for key in site_slice.open_inputs)


def _publish_site_slice(
    con: duckdb.DuckDBPyConnection,
    *,
    relation: Callable[[str, str], str],
    registry: Registry,
    name: str,
    work: Path,
    base: str,
) -> tuple[dict | None, str | None]:
    """Write the site slice of a private mart; listed as not downloadable, uploaded for the site.

    Returns the manifest entry, or ``None`` and the reason it was skipped. A slice never aborts the
    publish: a missing source, rows that cannot be told apart by source or no rows only skip it.
    """
    site_slice = SITE_SLICES[name]
    inputs = (site_slice.source, *site_slice.open_inputs)
    unknown = [key for key in inputs if key not in registry.series]
    if unknown:
        log.warning("publish_site_slice_unknown_source", mart=name, source=", ".join(unknown))
        return None, "missing"
    if not site_slice.has_source_column and not _has_only_inputs(site_slice, inputs, registry):
        # Without the column, the rows of a second source would leave with those of this one.
        log.error(
            "publish_site_slice_mixed_sources", mart=name, inputs=MART_INPUTS[site_slice.mart]
        )
        return None, "private"
    columns = ", ".join(site_slice.columns)
    select = f"SELECT {columns} FROM {relation('gold', site_slice.mart)}"
    if site_slice.has_source_column:
        select += f" WHERE source = '{site_slice.source}'"
    credits = _credits(registry, inputs)
    try:
        info = _write_parquet(con, select, work / f"{name}.parquet", credits)
    except Exception as exc:  # noqa: BLE001 - a mart that is not there is reported, not fatal
        log.warning("publish_mart_unavailable", mart=name, error=str(exc))
        return None, "missing"
    if not info["rows"]:
        return None, "empty"
    log.info(
        "publish_site_slice",
        mart=name,
        rows=info["rows"],
        bytes=info["bytes"],
        source=site_slice.source,
    )
    entry = (
        {
            "name": name,
            "path": f"{base}/marts/{name}.parquet",
            "redistribution": "derived",
            "download": False,
        }
        | info
        | {"inputs": list(inputs), "attribution": credits}
    )
    return entry, None


def _catalog(registry: Registry, stats: dict[str, tuple[int, str, str]]) -> dict:
    series = []
    for s in registry.active():
        rows, first, last = stats.get(s.key, (None, None, None))
        series.append(
            {
                "key": s.key,
                "name": s.name,
                "domain": s.domain,
                "source": s.handler,
                "category": s.category,
                "unit": s.unit,
                "frequency": s.frequency,
                "fact": s.fact,
                "redistribution": s.redistribution,
                "attribution": attribution(s.handler, s.key).model_dump(),
                "rows": rows,
                "first_date": first,
                "last_date": last,
            }
        )
    return {"schema_version": SCHEMA_VERSION, "series": series}


def _json(payload: dict) -> bytes:
    return json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")


def publish(
    con: duckdb.DuckDBPyConnection,
    target: Target,
    *,
    run_id: str | None = None,
    registry: Registry | None = None,
    relation: Callable[[str, str], str] = _lake_relation,
    keep: int = 30,
) -> dict:
    """Build one snapshot and make it the latest. Returns its manifest.

    ``relation(layer, table)`` gives the SQL relation to read a lakehouse table from;
    the default scans the Delta tables, tests pass in-memory ones. Everything is built
    locally first, so a run that produces no mart raises :class:`PublishError` before
    anything is uploaded and ``latest.json`` keeps pointing at the previous snapshot.
    """
    registry = registry or load_registry()
    now = datetime.now(UTC)
    run_id = run_id or now.strftime("%Y%m%dT%H%M%SZ")
    first_run = os.getenv("OFL_PUBLISH_FIRST_RUN")
    if first_run and run_id < first_run:
        # Stop before any upload: publishing it would overwrite a withdrawn run and make it the latest.
        raise PublishError(f"run {run_id} is older than OFL_PUBLISH_FIRST_RUN={first_run}")
    base = f"snapshots/{run_id}"
    marts: list[dict] = []
    skipped: list[dict] = []
    uploads: list[tuple[str, Path]] = []

    with tempfile.TemporaryDirectory(prefix="ofl-publish-") as tmp:
        work = Path(tmp)
        for name in MODELS:
            if name in UNRELEASED_MARTS:
                continue
            tier = mart_tier(name, registry)
            # Site slices: see `_publish_site_slice`.
            slices = [key for key, item in SITE_SLICES.items() if item.mart == name]
            if tier == "private" and slices:
                for slice_name in slices:
                    entry, reason = _publish_site_slice(
                        con,
                        relation=relation,
                        registry=registry,
                        name=slice_name,
                        work=work,
                        base=base,
                    )
                    if entry is None:
                        skipped.append({"name": slice_name, "reason": reason})
                        continue
                    marts.append(entry)
                    uploads.append((entry["path"], work / f"{slice_name}.parquet"))
                continue
            if tier == "private":
                skipped.append({"name": name, "reason": "private"})
                continue
            path = work / f"{name}.parquet"
            credits = _credits(registry, MART_INPUTS[name])
            try:
                info = _write_parquet(con, f"SELECT * FROM {relation('gold', name)}", path, credits)
            except Exception as exc:  # noqa: BLE001 - a mart that is not there is reported, not fatal
                log.warning("publish_mart_unavailable", mart=name, error=str(exc))
                skipped.append({"name": name, "reason": "missing"})
                continue
            if not info["rows"]:
                skipped.append({"name": name, "reason": "empty"})
                continue
            key = f"{base}/marts/{name}.parquet"
            marts.append(
                {"name": name, "path": key, "redistribution": tier, "download": tier == "open"}
                | info
                | {"inputs": list(MART_INPUTS[name]), "attribution": credits}
            )
            # The target is public, so a listed file that may not be downloaded must not be there at all
            # (site slices are the one exception, handled above).
            if tier == "open":
                uploads.append((key, path))
            log.info("publish_mart", mart=name, rows=info["rows"], tier=tier)

        if not marts:
            raise PublishError(
                "no gold mart could be published; the previous snapshot stays latest"
            )

        open_keys = sorted(s.key for s in registry.active() if s.redistribution == "open")
        observations = None
        stats: dict[str, tuple[int, str, str]] = {}
        if open_keys:
            quoted = ", ".join(f"'{k}'" for k in open_keys)
            path = work / "observations.parquet"
            try:
                info = _write_parquet(
                    con,
                    f"SELECT series_id, date, value FROM {relation('silver', 'fact_observation')} "
                    f"WHERE series_id IN ({quoted}) ORDER BY series_id, date",
                    path,
                    _credits(registry, open_keys),
                )
                rows = con.execute(
                    f"SELECT series_id, count(*), min(date)::VARCHAR, max(date)::VARCHAR "
                    f"FROM read_parquet('{path.as_posix()}') GROUP BY 1"
                ).fetchall()
                stats = {r[0]: (r[1], r[2], r[3]) for r in rows}
                key = f"{base}/series/observations.parquet"
                observations = {
                    "path": key,
                    "series": len(stats),
                    "attribution": _credits(registry, open_keys),
                } | info
                uploads.append((key, path))
            except Exception as exc:  # noqa: BLE001 - the marts are still worth publishing
                log.warning("publish_observations_unavailable", error=str(exc))

        manifest = {
            "schema_version": SCHEMA_VERSION,
            "run_id": run_id,
            "generated_at": now.isoformat(timespec="seconds"),
            "marts": marts,
            "observations": observations,
            "catalog": f"{base}/catalog.json",
            "skipped": skipped,
        }
        for key, path in uploads:
            target.write(key, path.read_bytes(), "application/vnd.apache.parquet", _IMMUTABLE)

    target.write(
        f"{base}/catalog.json", _json(_catalog(registry, stats)), "application/json", _IMMUTABLE
    )
    target.write(f"{base}/manifest.json", _json(manifest), "application/json", _IMMUTABLE)
    _update_pointers(target, manifest, keep=keep)
    log.info("publish_done", run_id=run_id, marts=len(marts), skipped=len(skipped))
    return manifest


def _update_pointers(target: Target, manifest: dict, *, keep: int) -> None:
    """Filter public history before retention, preserve hidden files, and move ``latest.json``."""
    run_id = manifest["run_id"]
    raw = target.read("index.json")
    known = json.loads(raw)["snapshots"] if raw else []
    entry = {
        "run_id": run_id,
        "generated_at": manifest["generated_at"],
        "manifest": f"snapshots/{run_id}/manifest.json",
        "marts": {
            m["name"]: {"rows": m["rows"], "max_date": m.get("max_date")} for m in manifest["marts"]
        },
    }
    snapshots = [entry] + [s for s in known if s["run_id"] != run_id]
    first_run = os.getenv("OFL_PUBLISH_FIRST_RUN")
    if first_run:
        # Hidden releases stay in storage even when the visible history exceeds retention.
        snapshots = [snapshot for snapshot in snapshots if snapshot["run_id"] >= first_run]
    snapshots.sort(key=lambda s: s["generated_at"], reverse=True)
    kept, dropped = snapshots[:keep], snapshots[keep:]
    target.write(
        "index.json",
        _json({"schema_version": SCHEMA_VERSION, "snapshots": kept}),
        "application/json",
        _POINTER,
    )
    target.write(
        "latest.json",
        _json({k: entry[k] for k in ("run_id", "generated_at", "manifest")}),
        "application/json",
        _POINTER,
    )
    for old in dropped:
        target.delete(target.list(f"snapshots/{old['run_id']}/"))
        log.info("publish_pruned", run_id=old["run_id"])


def run_publish(*, run_id: str | None = None, keep: int = 30) -> dict:
    """Publish from the live lakehouse (reads only) to the configured target."""
    import duckdb

    from ofl.transform.gold.runner import configure_minio

    target = default_target()
    con = duckdb.connect()
    try:
        configure_minio(con)
        return publish(con, target, run_id=run_id, keep=keep)
    finally:
        con.close()
