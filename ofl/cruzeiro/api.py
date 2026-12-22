"""Public read-only HTTP boundary for verified snapshots and API keys."""

from contextlib import asynccontextmanager
from datetime import date
from typing import Annotated, Literal
from uuid import uuid4

from fastapi import FastAPI, Query, Request
from fastapi.exceptions import RequestValidationError
from starlette.concurrency import run_in_threadpool
from starlette.exceptions import HTTPException
from starlette.routing import Route

from ofl.platform.logging import get_logger

from . import queries
from .account_api import router as account_router
from .account_auth import check_account_request
from .auth import authenticate, connection_pool, record_response_usage
from .config import APISettings, SnapshotSettings
from .identity import IdentityVerifier
from .invite_preview import invite_preview
from .mcp import MCPTransport, check_mcp_request, create_mcp
from .problems import Problem, log_failure, problem_response
from .snapshot import SnapshotReader
from .snapshot_refresh import SnapshotRefresh

log = get_logger(__name__)

# The one public route under /api/v1 that takes no API key: the holder of an invitation link has no account yet.
INVITE_PREVIEW_PATH = "/api/v1/invites/preview"


def create_app(
    settings: APISettings | None = None, *, reader: SnapshotReader | None = None
) -> FastAPI:
    """Create the public service with application-owned pool and snapshot refresh."""
    settings = settings or APISettings()
    supplied_reader = reader is not None
    reader = reader or SnapshotReader(
        SnapshotSettings(
            snapshot_url=settings.snapshot_url, snapshot_read_url=settings.snapshot_read_url
        )
    )

    mcp = create_mcp()

    @asynccontextmanager
    async def lifespan(app):
        app.state.pool.open()
        refresh = SnapshotRefresh(reader, settings)
        if not supplied_reader:
            refresh.start()
        try:
            async with mcp.run():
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
    app.router.routes.append(Route("/mcp", endpoint=MCPTransport(mcp), methods=["POST"]))
    app.middleware("http")(_request_boundary)
    app.add_exception_handler(Problem, _problem_handler)
    app.add_exception_handler(HTTPException, _http_error)
    app.add_exception_handler(RequestValidationError, _validation_error)
    _register_probes(app)
    _register_series(app)
    _register_tables(app)
    _register_status(app)
    _register_invite_preview(app)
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
        if request.scope["path"] == "/mcp" and request.method == "POST":
            await run_in_threadpool(authenticate, request)
            await check_mcp_request(request)
        if (
            request.scope["path"].startswith("/api/v1/")
            and request.scope["path"] != INVITE_PREVIEW_PATH
        ):
            await run_in_threadpool(authenticate, request)
        if request.scope["path"].startswith("/account-api/"):
            await check_account_request(request)
        response = await call_next(request)
        if request.scope["path"] == "/mcp" and response.status_code >= 500:  # noqa: PLR2004
            # The library turns its own failures into replies, and its log messages are suppressed.
            log.error(
                "cruzeiro_mcp_transport_failed",
                request_id=request.state.request_id,
                status=response.status_code,
            )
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
    response.headers["Cache-Control"] = _cache_control(request.scope["path"])
    if getattr(request.state, "key_usage", None) is not None:
        await run_in_threadpool(record_response_usage, request, response.status_code)
    return response


def _cache_control(path: str) -> str:
    """Keep account answers and the invitation preview, which carry personal data or a secret, out of every cache."""
    if path.startswith("/account-api/") or path == INVITE_PREVIEW_PATH:
        return "no-store"
    return "private, no-cache"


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
        queries.acquire_version(request)
        return {"status": "ready"}


def _register_series(app: FastAPI) -> None:
    app.get("/api/v1/series")(queries.series_list)
    app.get("/api/v1/series/{key}")(queries.series_detail)
    app.get("/api/v1/series/{key}/observations")(_observations)


def _register_tables(app: FastAPI) -> None:
    app.get("/api/v1/tables")(queries.tables)
    app.get("/api/v1/tables/{name}/file")(queries.table_file)


def _register_invite_preview(app: FastAPI) -> None:
    app.post(INVITE_PREVIEW_PATH, include_in_schema=False)(invite_preview)


def _register_status(app: FastAPI) -> None:
    app.get("/api/v1/status")(queries.status)


def _observations(
    request: Request,
    key: str,
    *,
    bond: Annotated[
        str | None,
        Query(description="Required for tesouro_direto. Use a bond key from its series metadata."),
    ] = None,
    date_from: Annotated[date | None, Query(alias="from")] = None,
    date_to: Annotated[date | None, Query(alias="to")] = None,
    limit: Annotated[int, Query(ge=1, le=10000)] = 1000,
    cursor: Annotated[str | None, Query(max_length=4096)] = None,
    format: Literal["json", "csv"] = "json",
):
    return queries.observations(
        request,
        key,
        bond=bond,
        date_from=date_from,
        date_to=date_to,
        limit=limit,
        cursor=cursor,
        format=format,
    )
