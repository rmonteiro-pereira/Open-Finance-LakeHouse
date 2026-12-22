"""Short committed authentication and quota transactions in a bounded pool."""

import logging
import re
from datetime import UTC, datetime

import psycopg
from psycopg_pool import ConnectionPool, PoolTimeout
from starlette.requests import Request

from .config import APISettings
from .keys import VerifiedKey, parse, verify
from .problems import Problem, log_failure
from .rates import WINDOW_SECONDS, RateCount, UsageFamily, WindowKind, count_and_check


class PoolLogFilter(logging.Filter):
    """Suppress pool diagnostics that can include connection credentials."""

    def filter(self, record: logging.LogRecord) -> bool:
        """Keep connection failure text out of application logs."""
        return False


def connection_pool(settings: APISettings) -> ConnectionPool:
    """Construct a bounded pool with explicit connect, statement and wait budgets."""
    logging.getLogger("psycopg.pool").addFilter(PoolLogFilter())
    return ConnectionPool(
        settings.database_url.get_secret_value(),
        min_size=0,
        max_size=4,
        max_waiting=16,
        timeout=2,
        reconnect_timeout=2,
        kwargs={"connect_timeout": 2, "options": "-c statement_timeout=3000 -c lock_timeout=3000"},
        open=False,
    )


def authenticate(request: Request) -> VerifiedKey:
    """Verify and count in one transaction that ends before snapshot access."""
    headers = request.headers.getlist("authorization")
    credential = ""
    if len(headers) == 1:
        scheme, separator, token = headers[0].partition(" ")
        if (
            scheme.lower() == "bearer"
            and separator
            and token
            and not any(c.isspace() for c in token)
        ):
            credential = token
    # Rejected before the pool, so junk keys cannot use up the connections of real ones.
    if parse(credential) is None:
        raise Problem(401, "unauthorized", "A valid bearer key is required")
    try:
        with request.app.state.pool.connection() as connection:
            verified = verify(connection, credential, request.app.state.settings)
            if verified is not None:
                family = _usage_family(request.scope["path"])
                now = verified.used_at
                request.state.key_usage = (verified.key.id, now.astimezone(UTC).date(), family)
                kinds: list[WindowKind] = ["minute", "day"]
                if family == "api_downloads" and request.method == "GET":
                    kinds.append("files_hour")
                counts = {
                    kind: count_and_check(connection, verified.key.id, kind, now=now)
                    for kind in kinds
                }
    except (psycopg.Error, PoolTimeout) as exc:
        log_failure("cruzeiro_database_unavailable", request.state.request_id, exc)
        raise Problem(503, "database_unavailable", "Service temporarily unavailable") from exc
    if verified is None:
        raise Problem(401, "unauthorized", "A valid bearer key is required")
    request.state.rate_headers = rate_headers(counts)
    denied = [count for count in counts.values() if not count.allowed]
    if denied:
        retry = max(_reset_seconds(count) for count in denied)
        request.state.rate_headers["Retry-After"] = str(retry)
        raise Problem(429, "rate_limited", "Request limit exceeded")
    request.state.verified = verified
    return verified


def _usage_family(path: str) -> UsageFamily:
    if path == "/mcp":
        return "mcp"
    if re.fullmatch(r"/api/v1/tables/[^/]+/file", path):
        return "api_downloads"
    return "api_data"


def record_response_usage(request: Request, status: int) -> None:
    """Record an authenticated request once its HTTP status is known."""
    key_id, utc_day, family = request.state.key_usage
    kind = getattr(request.state, "usage_kind", "catálogo")
    is_error = status // 100 in (4, 5)
    try:
        with request.app.state.pool.connection() as connection:
            # Autocommit keeps the single upsert to one exchange, replacing the old clock query.
            connection.autocommit = True
            try:
                connection.execute(
                    "SELECT record_key_usage(%s, %s, %s, %s, %s)",
                    (key_id, utc_day, family, kind, is_error),
                )
            finally:
                connection.autocommit = False
    except (psycopg.Error, PoolTimeout) as exc:
        log_failure("cruzeiro_usage_write_failed", request.state.request_id, exc)


def _reset_seconds(count: RateCount) -> int:
    return max(1, int((count.resets_at - datetime.now(UTC)).total_seconds()) + 1)


def rate_headers(counts: dict[str, RateCount]) -> dict[str, str]:
    """Expose each enforced fixed window, including its remaining allowance."""
    return {
        "RateLimit": ", ".join(
            f'"{kind}";r={max(0, count.limit - count.count)};t={_reset_seconds(count)}'
            for kind, count in counts.items()
        ),
        "RateLimit-Policy": ", ".join(
            f'"{kind}";q={count.limit};w={WINDOW_SECONDS[kind]}' for kind, count in counts.items()
        ),
    }
