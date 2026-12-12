"""Build immutable public-data versions and swap them only after full validation."""

import hashlib
import io
import math
from bisect import bisect_left, bisect_right
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from threading import Lock
from types import MappingProxyType

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from .config import SnapshotSettings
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


@dataclass(frozen=True)
class Observation:
    """Preserve a Parquet value and its observation date without float coercion."""

    date: date
    value: Numeric


@dataclass(frozen=True)
class SeriesIndex:
    """Keep ordered dates beside values for logarithmic interval lookups."""

    dates: tuple[date, ...]
    rows: tuple[Observation, ...]


@dataclass(frozen=True)
class SnapshotVersion:
    """Pin catalog, observations and downloadable bytes for one complete request."""

    run_id: str
    generated_at: datetime
    series: Mapping[str, SeriesMetadata]
    tables: Mapping[str, TableDescriptor]
    _observations: Mapping[str, SeriesIndex]
    _files: Mapping[str, bytes]

    def observations(
        self,
        key: str,
        *,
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
        index = self._observations.get(key)
        if index is None:
            return ()
        start = bisect_left(index.dates, date_from) if date_from is not None else 0
        end = bisect_right(index.dates, date_to) if date_to is not None else len(index.rows)
        return index.rows[min(start + offset, end) : min(start + offset + limit, end)]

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
            "run_id": self.run_id,
            "generated_at": self.generated_at,
            "age_seconds": max(0.0, (now - self.generated_at).total_seconds()),
        }


def _unique(records, attribute: str) -> dict:
    result = {getattr(record, attribute): record for record in records}
    if len(result) != len(records):
        raise SnapshotError(f"duplicate snapshot {attribute}")
    return result


def _parquet(payload: bytes, descriptor: FileDescriptor) -> pa.Table:
    if hashlib.sha256(payload).hexdigest() != descriptor.sha256:
        raise SnapshotError(f"checksum mismatch: {descriptor.path}")
    if len(payload) != descriptor.bytes:
        raise SnapshotError(f"byte count mismatch: {descriptor.path}")
    try:
        table = pq.read_table(io.BytesIO(payload))
        with duckdb.connect(config={"threads": 1, "memory_limit": "128MB"}) as connection:
            columns = connection.from_arrow(table).columns
            types = [str(kind) for kind in connection.from_arrow(table).types]
    except (pa.ArrowException, duckdb.Error) as exc:
        raise SnapshotError(f"invalid Parquet: {descriptor.path}") from exc
    if table.num_rows != descriptor.rows:
        raise SnapshotError(f"row count mismatch: {descriptor.path}")
    expected = [(column.name, column.type) for column in descriptor.columns]
    if list(zip(columns, types, strict=True)) != expected:
        raise SnapshotError(f"column mismatch: {descriptor.path}")
    return table


def _observation_index(table: pa.Table, series: Mapping[str, SeriesMetadata]) -> dict:
    if table.column_names != ["series_id", "date", "value"]:
        raise SnapshotError("incompatible observation columns")
    if not pa.types.is_string(table.schema.field("series_id").type):
        raise SnapshotError("observation series identity must be a string")
    if not pa.types.is_date(table.schema.field("date").type):
        raise SnapshotError("observation date must be a date")
    value_type = table.schema.field("value").type
    if not (
        pa.types.is_floating(value_type)
        or pa.types.is_integer(value_type)
        or pa.types.is_decimal(value_type)
    ):
        raise SnapshotError("observation values must be numeric")
    grouped: dict[str, list[Observation]] = {}
    keys = table.column("series_id").to_pylist()
    dates = table.column("date").to_pylist()
    values = table.column("value").to_pylist()
    for key, day, raw_value in zip(keys, dates, values, strict=True):
        value = raw_value
        if key not in series or series[key].redistribution != "open" or day is None:
            raise SnapshotError("non-open or invalid observation identity")
        if isinstance(value, float) and math.isnan(value):
            value = None
        if value is not None and not math.isfinite(value):
            raise SnapshotError("infinite observation value")
        grouped.setdefault(key, []).append(Observation(day, value))
    return {key: _series_index(rows) for key, rows in grouped.items()}


def _series_index(rows: list[Observation]) -> SeriesIndex:
    ordered = tuple(sorted(rows, key=lambda row: row.date))
    dates = tuple(row.date for row in ordered)
    if len(set(dates)) != len(dates):
        raise SnapshotError("duplicate observation dates")
    return SeriesIndex(dates, ordered)


class SnapshotReader:
    """Hold the last complete version; failed refreshes never change current data."""

    def __init__(self, settings: SnapshotSettings):
        self._http = SnapshotHTTP(settings.snapshot_url)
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

    def _file(self, descriptor: FileDescriptor) -> tuple[bytes, pa.Table]:
        if descriptor.bytes > FILE_BYTES:
            raise SnapshotError(f"declared file size exceeds limit: {descriptor.path}")
        payload = self._http.read(descriptor.path, FILE_BYTES)
        return payload, _parquet(payload, descriptor)

    def _build(self) -> SnapshotVersion:
        pointer = Pointer.model_validate_json(self._http.read("latest.json", METADATA_BYTES))
        manifest_path = release_path(pointer.manifest, pointer.run_id)
        if manifest_path != f"snapshots/{pointer.run_id}/manifest.json":
            raise SnapshotError("manifest path does not match snapshot identity")
        manifest = Manifest.model_validate_json(self._http.read(manifest_path, METADATA_BYTES))
        if (manifest.run_id, manifest.generated_at) != (pointer.run_id, pointer.generated_at):
            raise SnapshotError("manifest identity does not match latest pointer")
        _validate_paths(manifest)
        catalog = Catalog.model_validate_json(self._http.read(manifest.catalog, METADATA_BYTES))
        series = _unique(catalog.series, "key")
        tables = _unique(manifest.marts, "name")
        files = {}
        for name, descriptor in tables.items():
            if descriptor.redistribution != "open" and descriptor.download:
                raise SnapshotError(f"non-open table marked downloadable: {name}")
            if descriptor.redistribution == "open" and descriptor.download:
                files[name], _ = self._file(descriptor)
        observations = {}
        if manifest.observations is not None:
            _, table = self._file(manifest.observations)
            observations = _observation_index(table, series)
        return SnapshotVersion(
            manifest.run_id,
            manifest.generated_at,
            MappingProxyType(series),
            MappingProxyType(tables),
            MappingProxyType(observations),
            MappingProxyType(files),
        )


def _validate_paths(manifest: Manifest) -> None:
    release_path(manifest.catalog, manifest.run_id)
    descriptors = list(manifest.marts)
    if manifest.observations is not None:
        descriptors.append(manifest.observations)
    paths = [release_path(descriptor.path, manifest.run_id) for descriptor in descriptors]
    if len(set(paths)) != len(paths):
        raise SnapshotError("duplicate snapshot asset paths")
