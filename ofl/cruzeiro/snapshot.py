"""Build immutable public-data versions and swap them only after full validation."""

import hashlib
import math
from bisect import bisect_left, bisect_right
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from itertools import groupby
from threading import Lock
from types import MappingProxyType

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .config import SnapshotSettings
from .representations import file_etag
from .snapshot_contract import (
    Catalog,
    FileDescriptor,
    Manifest,
    Pointer,
    SeriesMetadata,
    SnapshotError,
    TableDescriptor,
    release_path,
)
from .snapshot_http import FILE_BYTES, METADATA_BYTES, SnapshotHTTP

Numeric = int | float | Decimal | None
MAX_PAGE_SIZE = 10000
MAX_UNCOMPRESSED_BYTES = 64 * 1024**2
MAX_OBSERVATION_ROWS = 500000
DECODE_ROWS = 10000
EPOCH_ORDINAL = date(1970, 1, 1).toordinal()
TREASURY_KEY = "tesouro_direto"


@dataclass(frozen=True, slots=True)
class Observation:
    """Preserve a Parquet value and its observation date without float coercion."""

    date: date
    value: Numeric


@dataclass(frozen=True)
class SeriesIndex:
    """Keep ordered dates beside values for logarithmic interval lookups."""

    dates: memoryview
    values: pa.Array


@dataclass(frozen=True)
class SnapshotVersion:
    """Pin catalog, observations and downloadable bytes for one complete request."""

    run_id: str
    generated_at: datetime
    fingerprint: str
    catalog_url: str
    _pointer_bytes: bytes
    _manifest_bytes: bytes
    file_etags: Mapping[str, str]
    series: Mapping[str, SeriesMetadata]
    tables: Mapping[str, TableDescriptor]
    stock_codes: frozenset[str]
    _observations: Mapping[str, SeriesIndex]
    _treasury_yields: Mapping[str, SeriesIndex]
    _files: Mapping[str, bytes]

    @property
    def treasury_bond_keys(self) -> tuple[str, ...]:
        """List canonical bond keys with published sell yields."""
        return tuple(sorted(self._treasury_yields))

    def observations(
        self,
        key: str,
        *,
        bond: str | None = None,
        date_from: date | None = None,
        date_to: date | None = None,
        offset: int = 0,
        limit: int = 1000,
    ) -> tuple[Observation, ...]:
        """Read only the requested series and interval, with bounded pagination."""
        if key not in self.series or self.series[key].redistribution != "open":
            raise LookupError("series observations unavailable")
        if not 1 <= limit <= MAX_PAGE_SIZE or offset < 0:
            raise ValueError("invalid observation page bounds")
        if date_from is not None and date_to is not None and date_from > date_to:
            raise ValueError("date interval reversed")
        index = (
            self._treasury_yields.get(bond)
            if key == TREASURY_KEY and bond is not None
            else self._observations.get(key)
        )
        if index is None:
            return ()
        start = (
            bisect_left(index.dates, date_from.toordinal() - EPOCH_ORDINAL)
            if date_from is not None
            else 0
        )
        end = (
            bisect_right(index.dates, date_to.toordinal() - EPOCH_ORDINAL)
            if date_to is not None
            else len(index.dates)
        )
        first = min(start + offset, end)
        last = min(start + offset + limit, end)
        values = index.values.slice(first, last - first).to_pylist()
        return tuple(
            Observation(date.fromordinal(day + EPOCH_ORDINAL), value)
            for day, value in zip(index.dates[first:last], values, strict=True)
        )

    def table_file(self, name: str) -> bytes:
        """Return original verified Parquet bytes only for downloadable open tables."""
        if name not in self._files:
            raise LookupError("table file unavailable")
        return self._files[name]

    def status(self, *, now: datetime) -> dict:
        """Report version and age using the caller's timezone-aware clock."""
        if now.tzinfo is None:
            raise ValueError("status clock needs a timezone")
        return {
            "snapshot_id": self.run_id,
            "generated_at": self.generated_at,
            "age_seconds": max(0.0, (now - self.generated_at).total_seconds()),
        }


def _unique(records, attribute: str) -> dict:
    result = {getattr(record, attribute): record for record in records}
    if len(result) != len(records):
        raise SnapshotError(f"duplicate snapshot {attribute}")
    return result


def _parquet(payload: bytes, descriptor: FileDescriptor, *, observations: bool) -> pq.ParquetFile:
    if hashlib.sha256(payload).hexdigest() != descriptor.sha256:
        raise SnapshotError(f"checksum mismatch: {descriptor.path}")
    if len(payload) != descriptor.bytes:
        raise SnapshotError(f"byte count mismatch: {descriptor.path}")
    try:
        parquet = pq.ParquetFile(pa.BufferReader(payload))
        metadata = parquet.metadata
        if metadata.num_rows != descriptor.rows:
            raise SnapshotError(f"row count mismatch: {descriptor.path}")
        if observations and metadata.num_rows > MAX_OBSERVATION_ROWS:
            raise SnapshotError("observation row limit exceeded")
        uncompressed = sum(
            metadata.row_group(index).total_byte_size for index in range(metadata.num_row_groups)
        )
        if uncompressed > MAX_UNCOMPRESSED_BYTES:
            raise SnapshotError(f"uncompressed size limit exceeded: {descriptor.path}")
        empty = pa.Table.from_batches([], schema=parquet.schema_arrow)
        with duckdb.connect(config={"threads": 1, "memory_limit": "32MB"}) as connection:
            relation = connection.from_arrow(empty)
            columns = relation.columns
            types = [str(kind) for kind in relation.types]
    except (pa.ArrowException, duckdb.Error) as exc:
        raise SnapshotError(f"invalid Parquet: {descriptor.path}") from exc
    expected = [(column.name, column.type) for column in descriptor.columns]
    if list(zip(columns, types, strict=True)) != expected:
        raise SnapshotError(f"column mismatch: {descriptor.path}")
    return parquet


def _check_observation_schema(schema: pa.Schema) -> None:
    if schema.names != ["series_id", "date", "value"]:
        raise SnapshotError("incompatible observation columns")
    if not pa.types.is_string(schema.field("series_id").type):
        raise SnapshotError("observation series identity must be a string")
    if not pa.types.is_date(schema.field("date").type):
        raise SnapshotError("observation date must be a date")
    value_type = schema.field("value").type
    if not (
        pa.types.is_floating(value_type)
        or pa.types.is_integer(value_type)
        or pa.types.is_decimal(value_type)
    ):
        raise SnapshotError("observation values must be numeric")


def _open_observations(payload: bytes, open_keys: list[str]) -> pa.Table | None:
    """Decode small batches, replacing each identity by its position among the open series."""
    # A repeated identity is stored once in the file. Keeping it encoded stops a small file from
    # growing to many times the pod's memory before its identities have been checked.
    parquet = pq.ParquetFile(pa.BufferReader(payload), read_dictionary=["series_id"])
    known = pa.array(open_keys, pa.string())
    batches = []
    for batch in parquet.iter_batches(batch_size=DECODE_ROWS, use_threads=False):
        identities = batch.column("series_id")
        positions = pc.index_in(identities.dictionary, value_set=known).take(identities.indices)
        if positions.null_count:
            raise SnapshotError("non-open or invalid observation identity")
        batches.append(
            pa.record_batch(
                {
                    "position": positions,
                    "date": batch.column("date"),
                    "value": batch.column("value"),
                }
            )
        )
    return pa.Table.from_batches(batches) if batches else None


def _observation_index(
    payload: bytes, schema: pa.Schema, series: Mapping[str, SeriesMetadata]
) -> dict[str, SeriesIndex]:
    _check_observation_schema(schema)
    open_keys = sorted(key for key, item in series.items() if item.redistribution == "open")
    observations = _open_observations(payload, open_keys)
    if observations is None:
        return {}
    return _group_observations(observations, open_keys)


def _group_observations(observations: pa.Table, keys: list[str]) -> dict[str, SeriesIndex]:
    ordered = observations.sort_by([("position", "ascending"), ("date", "ascending")])
    grouped = {}
    start = 0
    for position, entries in groupby(ordered.column("position").to_pylist()):
        count = sum(1 for _ in entries)
        grouped[keys[position]] = _series_index(ordered.slice(start, count))
        start += count
    return grouped


def _treasury_index(payload: bytes) -> dict[str, SeriesIndex]:
    # Keep repeated identities encoded, as for scalar observations.
    columns = ["bond_key", "date", "yield", "source"]
    parquet = pq.ParquetFile(pa.BufferReader(payload), read_dictionary=["bond_key", "source"])
    batches = []
    for batch in parquet.iter_batches(columns=columns, batch_size=DECODE_ROWS, use_threads=False):
        source = batch.column("source")
        if source.null_count or not pc.all(pc.equal(source.dictionary, TREASURY_KEY)).as_py():
            raise SnapshotError("unexpected source in Tesouro Direto slice")
        bonds = batch.column("bond_key")
        if bonds.null_count or pc.any(pc.equal(bonds.dictionary, "")).as_py():
            raise SnapshotError("invalid Tesouro Direto bond key")
        batches.append(
            pa.record_batch({"bond": bonds, "date": batch["date"], "value": batch["yield"]})
        )
    if not batches:
        return {}
    quotes = pa.Table.from_batches(batches).unify_dictionaries()
    bonds = quotes.column("bond")
    return _group_observations(
        pa.table(
            {
                "position": pa.chunked_array([chunk.indices for chunk in bonds.chunks]),
                "date": quotes.column("date"),
                "value": quotes.column("value"),
            }
        ),
        bonds.chunk(0).dictionary.to_pylist(),
    )


def _series_index(table: pa.Table) -> SeriesIndex:
    days = table.column("date").cast(pa.date32()).cast(pa.int32()).combine_chunks()
    if days.null_count:
        raise SnapshotError("invalid observation date")
    dates = memoryview(days.buffers()[1]).cast("i").toreadonly()
    earliest = date.min.toordinal() - EPOCH_ORDINAL
    latest = date.max.toordinal() - EPOCH_ORDINAL
    if dates[0] < earliest or dates[-1] > latest:
        raise SnapshotError("observation date outside the supported calendar")
    if any(dates[index] == dates[index - 1] for index in range(1, len(dates))):
        raise SnapshotError("duplicate observation dates")
    values = table.column("value").combine_chunks()
    normalized = []
    for scalar in values:
        value = scalar.as_py()
        if isinstance(value, float) and math.isnan(value):
            value = None
        if value is not None and not math.isfinite(value):
            raise SnapshotError("infinite observation value")
        normalized.append(value)
    return SeriesIndex(dates, pa.array(normalized, type=values.type))


class SnapshotReader:
    """Hold the last complete version; failed refreshes never change current data."""

    def __init__(self, settings: SnapshotSettings):
        self._http = SnapshotHTTP(settings.snapshot_read_url or settings.snapshot_url)
        self._public_root = settings.snapshot_url
        self._version: SnapshotVersion | None = None
        self._refresh_lock = Lock()
        self.last_error: str | None = None

    def acquire(self) -> SnapshotVersion:
        """Capture one immutable version to retain until a request finishes."""
        version = self._version
        if version is None:
            raise LookupError("no validated snapshot available")
        return version

    def refresh(self) -> SnapshotVersion:
        """Validate a whole candidate before swapping the serving reference."""
        with self._refresh_lock:
            try:
                candidate = self._build()
            except Exception as exc:  # noqa: BLE001 - any failure must show in the status and keep the old version
                self.last_error = f"{type(exc).__name__}: {exc}"
                raise SnapshotError("snapshot refresh refused; previous version retained") from exc
            self._version = candidate
            self.last_error = None
            return candidate

    def cancel_refresh(self) -> None:
        """Stop current and future HTTP reads during application shutdown."""
        self._http.cancelled.set()

    def _file(
        self, descriptor: FileDescriptor, *, observations: bool = False
    ) -> tuple[bytes, pq.ParquetFile]:
        payload = self._http.read(descriptor.path, FILE_BYTES)
        return payload, _parquet(payload, descriptor, observations=observations)

    def _build(self) -> SnapshotVersion:
        pointer_bytes = self._http.read("latest.json", METADATA_BYTES)
        pointer = Pointer.model_validate_json(pointer_bytes)
        manifest_path = release_path(pointer.manifest, pointer.run_id)
        if manifest_path != f"snapshots/{pointer.run_id}/manifest.json":
            raise SnapshotError("manifest path does not match snapshot identity")
        manifest_bytes = self._http.read(manifest_path, METADATA_BYTES)
        current = self._version
        if current is not None and (pointer_bytes, manifest_bytes) == (
            current._pointer_bytes,
            current._manifest_bytes,
        ):
            return current
        manifest = Manifest.model_validate_json(manifest_bytes)
        if (manifest.run_id, manifest.generated_at) != (pointer.run_id, pointer.generated_at):
            raise SnapshotError("manifest identity does not match latest pointer")
        _validate_paths(manifest)
        catalog_bytes = self._http.read(manifest.catalog, METADATA_BYTES)
        catalog = Catalog.model_validate_json(catalog_bytes)
        series = _unique(catalog.series, "key")
        tables = _unique(manifest.marts, "name")
        downloadable = _downloadable(tables, series)
        descriptors = [*downloadable.values()]
        treasury_slice = _treasury_slice(tables, series)
        if treasury_slice is not None:
            descriptors.append(treasury_slice)
        equity_slice = _equity_slice(tables)
        if equity_slice is not None:
            descriptors.append(equity_slice)
        if manifest.observations is not None:
            descriptors.append(manifest.observations)
        if sum(descriptor.bytes for descriptor in descriptors) > FILE_BYTES:
            raise SnapshotError("cumulative file size limit exceeded")
        fingerprint = hashlib.sha256(manifest_bytes + catalog_bytes).hexdigest()
        files = {name: self._file(descriptor)[0] for name, descriptor in downloadable.items()}
        observations = {}
        if manifest.observations is not None:
            payload, parquet = self._file(manifest.observations, observations=True)
            observations = _observation_index(payload, parquet.schema_arrow, series)
        # A bad observation file is refused before decoding either site slice.
        stock_codes = frozenset()
        if equity_slice is not None:
            stock_codes = _stock_codes(self._file(equity_slice)[1])
        treasury_yields = {}
        if treasury_slice is not None:
            payload, _ = self._file(treasury_slice, observations=True)
            treasury_yields = _treasury_index(payload)
        return SnapshotVersion(
            run_id=manifest.run_id,
            generated_at=manifest.generated_at,
            fingerprint=fingerprint,
            catalog_url=self._public_root + manifest.catalog,
            _pointer_bytes=pointer_bytes,
            _manifest_bytes=manifest_bytes,
            file_etags=MappingProxyType(
                {
                    name: file_etag(fingerprint, descriptor.sha256)
                    for name, descriptor in downloadable.items()
                }
            ),
            series=MappingProxyType(series),
            tables=MappingProxyType(tables),
            stock_codes=stock_codes,
            _observations=MappingProxyType(observations),
            _treasury_yields=MappingProxyType(treasury_yields),
            _files=MappingProxyType(files),
        )


def _treasury_slice(
    tables: Mapping[str, TableDescriptor], series: Mapping[str, SeriesMetadata]
) -> TableDescriptor | None:
    """Select the published Tesouro-only curve slice under its existing manifest contract."""
    descriptor = tables.get("mart_yield_curve")
    metadata = series.get(TREASURY_KEY)
    if (
        descriptor is None
        or descriptor.redistribution != "derived"
        or descriptor.download
        or descriptor.inputs != (TREASURY_KEY,)
        or metadata is None
        or metadata.redistribution != "open"
        or metadata.source != TREASURY_KEY
    ):
        return None
    return descriptor


def _equity_slice(tables: Mapping[str, TableDescriptor]) -> TableDescriptor | None:
    """The site slice of the B3 daily prices: derived, not downloadable, built only from b3_cotahist."""
    descriptor = tables.get("mart_equity_daily")
    if (
        descriptor is None
        or descriptor.redistribution != "derived"
        or descriptor.download
        or descriptor.inputs != ("b3_cotahist",)
    ):
        return None
    return descriptor


def _stock_codes(parquet: pq.ParquetFile) -> frozenset[str]:
    """The stock codes the site shows, read from the slice's `symbol` column only."""
    if "symbol" not in parquet.schema_arrow.names:
        raise SnapshotError("equity slice has no symbol column")
    codes: set[str] = set()
    for batch in parquet.iter_batches(columns=["symbol"], batch_size=DECODE_ROWS):
        codes.update(
            symbol
            for symbol in pc.unique(batch.column("symbol")).to_pylist()
            if isinstance(symbol, str)
        )
    return frozenset(codes)


def _downloadable(
    tables: Mapping[str, TableDescriptor], series: Mapping[str, SeriesMetadata]
) -> dict[str, TableDescriptor]:
    downloadable = {}
    for name, descriptor in tables.items():
        if descriptor.redistribution != "open" and descriptor.download:
            raise SnapshotError(f"non-open table marked downloadable: {name}")
        if descriptor.redistribution == "open" and descriptor.download:
            if not descriptor.inputs or any(
                key not in series or series[key].redistribution != "open"
                for key in descriptor.inputs
            ):
                raise SnapshotError(f"table inputs are not open catalog series: {name}")
            downloadable[name] = descriptor
    return downloadable


def _validate_paths(manifest: Manifest) -> None:
    release_path(manifest.catalog, manifest.run_id)
    descriptors = list(manifest.marts)
    if manifest.observations is not None:
        descriptors.append(manifest.observations)
    paths = [release_path(descriptor.path, manifest.run_id) for descriptor in descriptors]
    if len(set(paths)) != len(paths):
        raise SnapshotError("duplicate snapshot asset paths")
