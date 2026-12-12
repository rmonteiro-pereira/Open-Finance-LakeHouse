"""Shared fixed-window request counts maintained atomically by PostgreSQL."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal

from psycopg import Connection
from psycopg.rows import tuple_row

WindowKind = Literal["minute", "day", "files_hour"]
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
