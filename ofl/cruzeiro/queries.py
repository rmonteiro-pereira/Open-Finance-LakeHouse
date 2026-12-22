"""Shared authorized snapshot queries and exact public representations."""

import re
from datetime import UTC, date, datetime
from typing import Literal

from fastapi import Request

from ofl.attribution import attribution

from .pagination import Cursor, decode_cursor, encode_cursor
from .problems import Problem
from .representations import credit_links, data_response, observation_response
from .snapshot import TREASURY_KEY
from .snapshot_contract import series_usage_kind, table_usage_kind

TREASURY_OBSERVATIONS_PATH = f"/api/v1/series/{TREASURY_KEY}/observations"


def acquire_version(request: Request, scope: str | None = None):
    """Authorize and pin one immutable snapshot."""
    if scope and scope not in request.state.verified.key.scopes:
        raise Problem(403, "insufficient_scope", "Required scope is missing")
    try:
        return request.app.state.reader.acquire()
    except LookupError as exc:
        raise Problem(503, "snapshot_unavailable", "No snapshot available") from exc


def visible_series(metadata) -> bool:
    """Share the public catalog visibility rule across readers and account additions."""
    return metadata is not None and metadata.redistribution != "private"


def require_series(version, key):
    """Return visible catalog metadata or the same absence for private and unknown keys."""
    metadata = version.series.get(key)
    if not visible_series(metadata):
        raise Problem(404, "not_found", "Series not found")
    return metadata


# Four letters or digits and one or two digits: B3SA3 has a digit among its first four characters.
STOCK_KEY_PATTERN = re.compile(r"acao_([A-Z0-9]{4}[0-9]{1,2})")


def is_followable_stock_key(key: str, stock_codes: frozenset[str]) -> bool:
    """Accept only the site's upper-case `acao_<CODE>` key for a code the published snapshot carries."""
    match = STOCK_KEY_PATTERN.fullmatch(key)
    return match is not None and match.group(1) in stock_codes


def require_followable_series(version, key):
    """Allow personal lists to hold a visible catalog series or a stock of the snapshot's site slice.

    The catalog is asked first, so a plain series never depends on the stock codes.
    Stocks have no catalog entry or public data route, so only the account lists accept them.
    """
    if visible_series(version.series.get(key)):
        return
    if is_followable_stock_key(key, version.stock_codes):
        return
    raise Problem(404, "not_found", "Series not found")


def _series_metadata(version, metadata):
    observation_metadata = {}
    available = False
    if metadata.redistribution == "open":
        if metadata.key == TREASURY_KEY:
            bond_keys = version.treasury_bond_keys
            available = bool(bond_keys)
            observation_metadata = {
                "observations_url": TREASURY_OBSERVATIONS_PATH,
                "bond_keys": bond_keys,
                "observation_unit": "percent_per_year",
            }
        else:
            available = bool(version.observations(metadata.key, limit=1))
    reason = None
    if metadata.redistribution == "derived":
        reason = "not_redistributable"
    elif not available:
        reason = "no_observations"
    return {
        **metadata.model_dump(),
        **observation_metadata,
        "available": available,
        "reason": reason,
        "attribution": attribution(metadata.source, metadata.key),
    }


def series_list(
    request: Request,
    source: str | None = None,
    domain: str | None = None,
    frequency: str | None = None,
):
    """Read the visible catalog using exact metadata filters."""
    version = acquire_version(request, "catalog:read")
    filters = {"source": source, "domain": domain, "frequency": frequency}
    items = [
        _series_metadata(version, item)
        for item in version.series.values()
        if visible_series(item)
        and all(value is None or getattr(item, name) == value for name, value in filters.items())
    ]
    return data_response(request, version, {"snapshot_id": version.run_id, "series": items})


def series_detail(request: Request, key: str):
    """Read one visible series and its availability."""
    version = acquire_version(request, "catalog:read")
    return data_response(
        request,
        version,
        {"snapshot_id": version.run_id, **_series_metadata(version, require_series(version, key))},
    )


def _table_attributions(version, table):
    """Give each distinct set of terms once, in the order of the table's inputs."""
    inputs = [version.series[key] for key in table.inputs if key in version.series]
    return list(dict.fromkeys(attribution(item.source, item.key) for item in inputs))


def tables(request: Request):
    """Read visible table metadata without fetching files."""
    version = acquire_version(request, "catalog:read")
    items = [
        {
            **item.model_dump(exclude={"path"}),
            "available": item.redistribution == "open" and item.download,
            "reason": "not_redistributable" if item.redistribution == "derived" else None,
            "attribution": _table_attributions(version, item),
        }
        for item in version.tables.values()
        if item.redistribution != "private"
    ]
    return data_response(request, version, {"snapshot_id": version.run_id, "tables": items})


def table_file(request: Request, name: str):
    """Read an authorized redistributable table file."""
    request.state.usage_kind = "outras"
    version = acquire_version(request, "files:read")
    item = version.tables.get(name)
    if item is None or item.redistribution == "private":
        raise Problem(404, "not_found", "Table not found")
    request.state.usage_kind = table_usage_kind(item, version.series)
    if item.redistribution != "open":
        raise Problem(403, "not_redistributable", "Redistribution is not permitted")
    if not item.download:
        raise Problem(404, "file_unavailable", "Table file is unavailable")
    return data_response(
        request,
        version,
        version.table_file(name),
        etag=version.file_etags[name],
        media_type="application/vnd.apache.parquet",
        headers={
            "X-Checksum-Sha256": item.sha256,
            "Content-Disposition": f'attachment; filename="{name}.parquet"',
            "Link": credit_links(
                version,
                {key: attribution(version.series[key].source, key) for key in item.inputs},
            ),
        },
    )


def status(request: Request):
    """Read snapshot health and the verified key limits."""
    version = acquire_version(request)
    key = request.state.verified.key
    payload = {
        **version.status(now=datetime.now(UTC)),
        "last_refresh_result": "failed" if request.app.state.reader.last_error else "success",
        "scopes": key.scopes,
        "expires_at": key.expires_at,
        "limits": {
            "minute": key.requests_per_minute,
            "day": key.requests_per_day,
            "files_hour": key.files_per_hour,
        },
    }
    return data_response(request, version, payload)


def observations(
    request: Request,
    key: str,
    *,
    bond: str | None = None,
    date_from: date | None = None,
    date_to: date | None = None,
    limit: int = 1000,
    cursor: str | None = None,
    format: Literal["json", "csv"] = "json",
):
    """Read an authorized page with signed continuation state."""
    request.state.usage_kind = "outras"
    version = acquire_version(request, "series:read")
    metadata = require_series(version, key)
    request.state.usage_kind = series_usage_kind(metadata)
    if metadata.redistribution != "open":
        raise Problem(403, "not_redistributable", "Redistribution is not permitted")
    if key == TREASURY_KEY:
        if bond is None:
            raise Problem(
                400,
                "bond_required",
                "Pass bond from bond_keys in the tesouro_direto series metadata",
            )
        if bond not in version.treasury_bond_keys:
            raise Problem(404, "not_found", "Tesouro Direto bond not found")
    elif bond is not None:
        raise Problem(400, "invalid_request", "The bond parameter is only for tesouro_direto")
    if date_from and date_to and date_from > date_to:
        raise Problem(400, "invalid_request", "Date interval is reversed")
    state = Cursor(
        snapshot=version.fingerprint,
        series=f"{key}:{bond}" if bond is not None else key,
        date_from=date_from.isoformat() if date_from else None,
        date_to=date_to.isoformat() if date_to else None,
        format=format,
        limit=limit,
        offset=1,
    )
    secret = request.app.state.settings.key_pepper.get_secret_value().encode()
    offset = decode_cursor(cursor, state, secret) if cursor is not None else 0
    rows = version.observations(
        key, bond=bond, date_from=date_from, date_to=date_to, offset=offset, limit=limit
    )
    following = version.observations(
        key, bond=bond, date_from=date_from, date_to=date_to, offset=offset + len(rows), limit=1
    )
    continuation = (
        encode_cursor(state.model_copy(update={"offset": offset + len(rows)}), secret)
        if following
        else None
    )
    terms = attribution(metadata.source, metadata.key)
    return observation_response(
        request, version, rows, continuation, format, attribution=terms, series_key=key
    )
