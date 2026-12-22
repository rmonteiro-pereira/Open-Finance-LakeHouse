"""Shared fixed-window request counts maintained atomically by PostgreSQL."""

from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Literal

from psycopg import Connection
from psycopg.rows import tuple_row

from .snapshot_contract import UsageKind

WindowKind = Literal["minute", "day", "files_hour"]
UsageFamily = Literal["api_data", "api_downloads", "mcp"]
USAGE_RETENTION_WEEKS = 8
WINDOW_SECONDS = {"minute": 60, "day": 86400, "files_hour": 3600}
LIMIT_COLUMNS = {
    "minute": "requests_per_minute",
    "day": "requests_per_day",
    "files_hour": "files_per_hour",
}


@dataclass(frozen=True)
class RateCount:
    """Report every counted attempt, its decision and the window reset."""

    count: int
    limit: int
    allowed: bool
    resets_at: datetime


def count_and_check(
    connection: Connection, key_id: str, kind: WindowKind, *, now: datetime
) -> RateCount:
    """Count one attempt without lost updates, including attempts over the limit."""
    if kind not in WINDOW_SECONDS or now.tzinfo is None:
        raise ValueError("supported window and timezone-aware time required")
    seconds = WINDOW_SECONDS[kind]
    start = datetime.fromtimestamp(int(now.timestamp()) // seconds * seconds, UTC)
    expires = start + timedelta(seconds=seconds)
    column = LIMIT_COLUMNS[kind]
    with connection.cursor(row_factory=tuple_row) as cursor:
        cursor.execute(
            "INSERT INTO rate_windows(key_id, kind, window_start, expires_at, request_count) "
            "VALUES (%s, %s, %s, %s, 1) ON CONFLICT (key_id, kind, window_start) "
            "DO UPDATE SET request_count = rate_windows.request_count + 1 "
            f"RETURNING request_count, (SELECT {column} FROM api_keys WHERE id = %s)",
            (key_id, kind, start, expires, key_id),
        )
        row = cursor.fetchone()
    return RateCount(count=row[0], limit=row[1], allowed=row[0] <= row[1], resets_at=expires)


def prune_windows(connection: Connection, *, before: datetime) -> int:
    """Remove expired counters in the caller's maintenance transaction."""
    if before.tzinfo is None:
        raise ValueError("timezone-aware retention boundary required")
    return connection.execute("DELETE FROM rate_windows WHERE expires_at <= %s", (before,)).rowcount


@dataclass(frozen=True)
class WeeklyUsage:
    """Aggregates for a key in the ISO week starting on this UTC date."""

    key_id: str
    monday: date
    days_used: int
    requests: int
    errors: int
    families: list[str]
    kinds: dict[UsageKind, int]


def weekly_usage(connection: Connection, *, weeks: int, today: date) -> list[WeeklyUsage]:
    """Read observed key-weeks, including the current week, with a database owner connection."""
    if not 1 <= weeks <= USAGE_RETENTION_WEEKS:
        raise ValueError(f"weeks must be between 1 and {USAGE_RETENTION_WEEKS}")
    first_monday = today - timedelta(days=today.weekday(), weeks=weeks - 1)
    with connection.cursor(row_factory=tuple_row) as cursor:
        cursor.execute(
            """
            SELECT key_id, date_trunc('week', utc_day::timestamp)::date AS monday,
                count(*), sum(request_count)::bigint, sum(error_count)::bigint,
                array_remove(ARRAY[
                    CASE WHEN bool_or(data_count > 0) THEN 'api_data' END,
                    CASE WHEN bool_or(download_count > 0) THEN 'api_downloads' END,
                    CASE WHEN bool_or(mcp_count > 0) THEN 'mcp' END
                ], NULL),
                jsonb_strip_nulls(jsonb_build_object(
                    'juros', nullif(sum(rates_count), 0),
                    'inflação', nullif(sum(inflation_count), 0),
                    'câmbio', nullif(sum(fx_count), 0),
                    'Tesouro', nullif(sum(treasury_count), 0),
                    'ações', nullif(sum(equities_count), 0),
                    'outras', nullif(sum(other_count), 0),
                    'catálogo', nullif(sum(catalog_count), 0)
                ))
            FROM key_daily_usage
            WHERE utc_day BETWEEN %s AND %s
            GROUP BY key_id, monday
            -- Byte order keeps the report the same whatever the database's collation.
            ORDER BY monday DESC, key_id COLLATE "C"
            """,
            (first_monday, today),
        )
        return [WeeklyUsage(*row) for row in cursor]


def prune_usage(connection: Connection, *, today: date) -> int:
    """Keep the last eight weeks of UTC dates, including today."""
    first_day = today - timedelta(weeks=USAGE_RETENTION_WEEKS) + timedelta(days=1)
    return connection.execute(
        "DELETE FROM key_daily_usage WHERE utc_day < %s", (first_day,)
    ).rowcount
