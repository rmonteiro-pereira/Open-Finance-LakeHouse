"""Public read-only HTTP boundary for verified snapshots and API keys."""

from contextlib import asynccontextmanager
from datetime import UTC, date, datetime
from typing import Annotated, Literal
from uuid import uuid4

from fastapi import FastAPI, Query, Request
from fastapi.exceptions import RequestValidationError
from starlette.concurrency import run_in_threadpool
from starlette.exceptions import HTTPException

from .account_api import router as account_router
from .account_auth import check_account_request
from .auth import authenticate, connection_pool
from .config import APISettings, SnapshotSettings
from .identity import IdentityVerifier
from .pagination import Cursor, decode_cursor, encode_cursor
from .problems import Problem, log_failure, problem_response
from .representations import data_response, observation_response
from .snapshot import SnapshotReader
from .snapshot_refresh import SnapshotRefresh


def create_app(
    settings: APISettings | None = None, *, reader: SnapshotReader | None = None
) -> FastAPI:
    """Create the public service with application-owned pool and snapshot refresh."""
    settings = settings or APISettings()
    supplied_reader = reader is not None
    reader = reader or SnapshotReader(SnapshotSettings(snapshot_url=settings.snapshot_url))

    @asynccontextmanager
    async def lifespan(app):
        app.state.pool.open()
        refresh = SnapshotRefresh(reader, settings)
        if not supplied_reader:
            refresh.start()
        try:
            yield
        finally:
            if not supplied_reader:
                await run_in_threadpool(refresh.stop)
            await run_in_threadpool(app.state.pool.close)

    app = FastAPI(
        title="Cruzeiro public API",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        lifespan=lifespan,
    )
    app.state.settings = settings
    app.state.reader = reader
    app.state.pool = connection_pool(settings)
    app.state.identity_verifier = (
        IdentityVerifier(settings.issuer, settings.jwks_url) if settings.issuer else None
    )
    app.include_router(account_router)
    app.middleware("http")(_request_boundary)
    app.add_exception_handler(Problem, _problem_handler)
    app.add_exception_handler(HTTPException, _http_error)
    app.add_exception_handler(RequestValidationError, _validation_error)
    _register_probes(app)
    _register_series(app)
    _register_tables(app)
    _register_status(app)
    from .openapi import public_schema  # noqa: PLC0415

    schema = public_schema(app)

    @app.get("/api/openapi.json", include_in_schema=False)
    def openapi_document():
        return schema

    return app


async def _request_boundary(request: Request, call_next):
    request.state.request_id = str(uuid4())
    request.state.rate_headers = {}
    try:
        if request.scope["path"].startswith("/api/v1/"):
            await run_in_threadpool(authenticate, request)
        if request.scope["path"].startswith("/account-api/"):
            await check_account_request(request)
        response = await call_next(request)
    except Problem as exc:
        response = problem_response(exc, request.state.request_id)
    except Exception as exc:  # noqa: BLE001 - unexpected errors must not expose credentials or internals
        log_failure("cruzeiro_request_failed", request.state.request_id, exc)
        response = problem_response(
            Problem(500, "internal_error", "Unexpected service error"), request.state.request_id
        )
    response.headers["X-Request-Id"] = request.state.request_id
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers.update(request.state.rate_headers)
    response.headers["Cache-Control"] = (
        "no-store" if request.scope["path"].startswith("/account-api/") else "private, no-cache"
    )
    return response


async def _problem_handler(request, exception):
    return problem_response(exception, request.state.request_id)


async def _http_error(request, exception):
    codes = {404: "not_found", 405: "method_not_allowed"}
    response = problem_response(
        Problem(
            exception.status_code,
            codes.get(exception.status_code, "http_error"),
            "Request cannot be served",
        ),
        request.state.request_id,
    )
    response.headers.update(exception.headers or {})
    return response


async def _validation_error(request, exception):
    return problem_response(
        Problem(400, "invalid_request", "Invalid request parameters"), request.state.request_id
    )


def _version(request: Request, scope: str | None = None):
    if scope and scope not in request.state.verified.key.scopes:
        raise Problem(403, "insufficient_scope", "Required scope is missing")
    try:
        return request.app.state.reader.acquire()
    except LookupError as exc:
        raise Problem(503, "snapshot_unavailable", "No snapshot available") from exc


def _series(version, key):
    metadata = version.series.get(key)
    if metadata is None or metadata.redistribution == "private":
        raise Problem(404, "not_found", "Series not found")
    return metadata


def _series_metadata(version, metadata):
    available = metadata.redistribution == "open" and bool(
        version.observations(metadata.key, limit=1)
    )
    reason = None
    if metadata.redistribution == "derived":
        reason = "not_redistributable"
    elif not available:
        reason = "no_observations"
    return {**metadata.model_dump(), "available": available, "reason": reason}


def _register_probes(app: FastAPI) -> None:
    @app.get("/healthz", include_in_schema=False)
    def health():
        return {"status": "ok"}

    @app.get("/readyz", include_in_schema=False)
    def ready(request: Request):
        from psycopg import Error  # noqa: PLC0415
        from psycopg_pool import PoolTimeout  # noqa: PLC0415

        try:
            with app.state.pool.connection() as connection:
                connection.execute("SELECT 1").fetchone()
        except (Error, PoolTimeout) as exc:
            log_failure("cruzeiro_database_unavailable", request.state.request_id, exc)
            raise Problem(503, "database_unavailable", "Service temporarily unavailable") from exc
        _version(request)
        return {"status": "ready"}


def _register_series(app: FastAPI) -> None:
    @app.get("/api/v1/series")
    def series_list(
        request: Request,
        source: str | None = None,
        domain: str | None = None,
        frequency: str | None = None,
    ):
        version = _version(request, "catalog:read")
        filters = {"source": source, "domain": domain, "frequency": frequency}
        items = [
            _series_metadata(version, item)
            for item in version.series.values()
            if item.redistribution != "private"
            and all(
                value is None or getattr(item, name) == value for name, value in filters.items()
            )
        ]
        return data_response(request, version, {"snapshot_id": version.run_id, "series": items})

    @app.get("/api/v1/series/{key}")
    def series_detail(request: Request, key: str):
        version = _version(request, "catalog:read")
        return data_response(
            request,
            version,
            {"snapshot_id": version.run_id, **_series_metadata(version, _series(version, key))},
        )

    app.get("/api/v1/series/{key}/observations")(_observations)


def _register_tables(app: FastAPI) -> None:
    @app.get("/api/v1/tables")
    def tables(request: Request):
        version = _version(request, "catalog:read")
        items = [
            {
                **item.model_dump(exclude={"path"}),
                "available": item.redistribution == "open" and item.download,
                "reason": "not_redistributable" if item.redistribution == "derived" else None,
            }
            for item in version.tables.values()
            if item.redistribution != "private"
        ]
        return data_response(request, version, {"snapshot_id": version.run_id, "tables": items})

    @app.get("/api/v1/tables/{name}/file")
    def table_file(request: Request, name: str):
        version = _version(request, "files:read")
        item = version.tables.get(name)
        if item is None or item.redistribution == "private":
            raise Problem(404, "not_found", "Table not found")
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
            },
        )


def _register_status(app: FastAPI) -> None:
    @app.get("/api/v1/status")
    def status(request: Request):
        version = _version(request)
        key = request.state.verified.key
        payload = {
            **version.status(now=datetime.now(UTC)),
            "last_refresh_result": "failed" if app.state.reader.last_error else "success",
            "scopes": key.scopes,
            "expires_at": key.expires_at,
            "limits": {
                "minute": key.requests_per_minute,
                "day": key.requests_per_day,
                "files_hour": key.files_per_hour,
            },
        }
        return data_response(request, version, payload)


def _observations(
    request: Request,
    key: str,
    *,
    date_from: Annotated[date | None, Query(alias="from")] = None,
    date_to: Annotated[date | None, Query(alias="to")] = None,
    limit: Annotated[int, Query(ge=1, le=10000)] = 1000,
    cursor: Annotated[str | None, Query(max_length=4096)] = None,
    format: Literal["json", "csv"] = "json",
):
    version = _version(request, "series:read")
    metadata = _series(version, key)
    if metadata.redistribution != "open":
        raise Problem(403, "not_redistributable", "Redistribution is not permitted")
    if date_from and date_to and date_from > date_to:
        raise Problem(400, "invalid_request", "Date interval is reversed")
    state = Cursor(
        snapshot=version.fingerprint,
        series=key,
        date_from=date_from.isoformat() if date_from else None,
        date_to=date_to.isoformat() if date_to else None,
        format=format,
        limit=limit,
        offset=1,
    )
    secret = request.app.state.settings.key_pepper.get_secret_value().encode()
    offset = decode_cursor(cursor, state, secret) if cursor is not None else 0
    rows = version.observations(
        key, date_from=date_from, date_to=date_to, offset=offset, limit=limit
    )
    following = version.observations(
        key, date_from=date_from, date_to=date_to, offset=offset + len(rows), limit=1
    )
    continuation = (
        encode_cursor(state.model_copy(update={"offset": offset + len(rows)}), secret)
        if following
        else None
    )
    return observation_response(request, version, rows, continuation, format)
