"""Typed public snapshot metadata and immutable-release path validation."""

import re
from collections.abc import Mapping
from typing import Annotated, Literal
from urllib.parse import urlsplit

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

Identifier = Annotated[str, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$")]
Tier = Literal["open", "derived", "private"]
UsageKind = Literal["juros", "inflação", "câmbio", "Tesouro", "ações", "outras", "catálogo"]


class SnapshotError(ValueError):
    """A candidate snapshot failed transport, integrity or licence validation."""


def snapshot_url(value: str) -> str:
    """Accept an HTTPS root, allowing plain HTTP only on literal loopback hosts."""
    hostname = urlsplit(value).hostname
    return _snapshot_root(value, plain_http=hostname in {"localhost", "127.0.0.1", "::1"})


def snapshot_read_url(value: str) -> str:
    """Accept a public root, or plain HTTP to a Service of the same cluster, which never leaves it."""
    hostname = urlsplit(value).hostname or ""
    if hostname.endswith(".svc.cluster.local"):
        return _snapshot_root(value, plain_http=True)
    return snapshot_url(value)


def _snapshot_root(value: str, *, plain_http: bool) -> str:
    parsed = urlsplit(value)
    if (
        parsed.scheme not in {"https", "http"}
        or (parsed.scheme == "http" and not plain_http)
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
        or "%" in parsed.path
        or "\\" in value
        or any(part in {".", ".."} for part in parsed.path.split("/"))
    ):
        raise SnapshotError(
            "snapshot URL must be an HTTPS root (HTTP only on localhost or, for reads, inside the cluster)"
        )
    try:
        _ = parsed.port
    except ValueError as exc:
        raise SnapshotError("invalid snapshot URL port") from exc
    return value.rstrip("/") + "/"


def release_path(path: str, run_id: str) -> str:
    """Require a literal object path under exactly one immutable release."""
    prefix = f"snapshots/{run_id}/"
    if not path.startswith(prefix) or not re.fullmatch(r"[A-Za-z0-9_./-]+", path):
        raise SnapshotError("snapshot path is outside its release")
    if any(part in {"", ".", ".."} for part in path.split("/")):
        raise SnapshotError("snapshot path contains an unsafe component")
    return path


FROZEN_METADATA = ConfigDict(frozen=True, strict=True, hide_input_in_errors=True)
SchemaVersion = Annotated[int, Field(strict=True, ge=1, le=1)]


class Pointer(BaseModel):
    """Locate a release and identify when it was generated."""

    model_config = FROZEN_METADATA
    run_id: Identifier
    generated_at: AwareDatetime
    manifest: str


class Column(BaseModel):
    """Describe one Parquet column using the publisher's DuckDB type spelling."""

    model_config = FROZEN_METADATA
    name: str = Field(min_length=1)
    type: str = Field(min_length=1)


class FileDescriptor(BaseModel):
    """Declare the exact content expected in a published Parquet file."""

    model_config = FROZEN_METADATA
    path: str
    sha256: str = Field(pattern=r"^[a-f0-9]{64}$")
    rows: int = Field(ge=0)
    bytes: int = Field(ge=0)
    columns: tuple[Column, ...]


class TableDescriptor(FileDescriptor):
    """Expose table metadata while retaining both redistribution restrictions."""

    name: Identifier
    redistribution: Tier
    download: bool
    inputs: tuple[str, ...]
    date_column: str | None = None
    min_date: str | None = None
    max_date: str | None = None


class Manifest(BaseModel):
    """Describe all assets in one supported snapshot release."""

    model_config = FROZEN_METADATA
    schema_version: SchemaVersion
    run_id: Identifier
    generated_at: AwareDatetime
    catalog: str
    observations: FileDescriptor | None
    marts: tuple[TableDescriptor, ...]


class SeriesMetadata(BaseModel):
    """Describe a series without granting access to non-open observations."""

    model_config = FROZEN_METADATA
    key: Identifier
    name: str
    domain: str
    source: str
    category: str | None
    unit: str
    frequency: str
    fact: str
    redistribution: Tier
    rows: int | None = Field(default=None, ge=0)
    first_date: str | None = None
    last_date: str | None = None


class Catalog(BaseModel):
    """Contain series metadata from the same release as the data files."""

    model_config = FROZEN_METADATA
    schema_version: SchemaVersion
    series: tuple[SeriesMetadata, ...]


_USAGE_KIND_BY_DOMAIN: dict[str, UsageKind] = {
    "rates": "juros",
    "inflation": "inflação",
    "fx": "câmbio",
}
_USAGE_KIND_BY_CATEGORY: dict[str, UsageKind] = {
    "government_bond": "Tesouro",
    "equity": "ações",
    "equity_index": "ações",
    "etf": "ações",
    "currency": "câmbio",
}
# These marts have a subject of their own even when their inputs span several categories.
_USAGE_KIND_BY_TABLE: dict[str, UsageKind] = {
    "mart_real_interest": "juros",
    "mart_di_curve_points": "juros",
    "mart_di_curve_slope": "juros",
    "mart_rate_futures_curve_terms": "juros",
    "mart_rate_futures_daily": "juros",
    "mart_copom_meeting_daily": "juros",
    "mart_copom_option_prices": "juros",
    "mart_copom_decision_eve": "juros",
    "mart_yield_curve": "Tesouro",
    "mart_equity_daily": "ações",
}


def series_usage_kind(metadata: SeriesMetadata | None) -> UsageKind:
    """Classify a catalog series using its published domain and category."""
    if metadata is None:
        return "outras"
    return _USAGE_KIND_BY_CATEGORY.get(
        metadata.category or "", _USAGE_KIND_BY_DOMAIN.get(metadata.domain, "outras")
    )


def table_usage_kind(table: TableDescriptor, series: Mapping[str, SeriesMetadata]) -> UsageKind:
    """Classify a table by its subject or by the kind shared by all its inputs."""
    if table.name in _USAGE_KIND_BY_TABLE:
        return _USAGE_KIND_BY_TABLE[table.name]
    kinds = {series_usage_kind(series.get(key)) for key in table.inputs}
    return kinds.pop() if len(kinds) == 1 else "outras"
