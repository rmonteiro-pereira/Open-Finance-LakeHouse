"""Personal followed-series storage without notifications or audit history."""

from datetime import datetime
from uuid import UUID

from psycopg import Connection
from pydantic import BaseModel, ConfigDict

from .accounts import AdmissionConflict, AdmissionMissing
from .pagination import KeyCursor, OwnerPage, SeriesCursor, owner_rows

MAX_FOLLOWED_SERIES = 200


class FollowRequest(BaseModel):
    """Accept one catalog series key without extra fields or coercion."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    series: str


class FollowedSeries(BaseModel):
    """Expose a followed key and its original creation date."""

    series: str
    created_at: datetime


def add(connection: Connection, user_id: UUID, request: FollowRequest) -> FollowedSeries:
    """Follow once under the caller's account mutation lock, preserving the first date."""
    row = connection.execute(
        "SELECT series, created_at FROM followed_series WHERE user_id = %s AND series = %s",
        (user_id, request.series),
    ).fetchone()
    if row is not None:
        return FollowedSeries(series=row[0], created_at=row[1])
    count = connection.execute(
        "SELECT count(*) FROM followed_series WHERE user_id = %s", (user_id,)
    ).fetchone()[0]
    if count >= MAX_FOLLOWED_SERIES:
        raise AdmissionConflict("followed series limit reached")
    row = connection.execute(
        "INSERT INTO followed_series(user_id, series) VALUES (%s, %s) RETURNING series, created_at",
        (user_id, request.series),
    ).fetchone()
    return FollowedSeries(series=row[0], created_at=row[1])


def list_followed(
    connection: Connection, user_id: UUID, *, cursor: SeriesCursor | None = None, limit: int = 1000
) -> OwnerPage[FollowedSeries]:
    """List the caller's keys in creation order using the common account pager."""
    position = KeyCursor(created_at=cursor.created_at, id=cursor.series) if cursor else None
    rows, last = owner_rows(
        connection,
        "SELECT id, series, created_at FROM "
        "(SELECT series AS id, series, created_at, user_id FROM followed_series) AS follows "
        "WHERE user_id = %s",
        position,
        limit,
        parameters=(user_id,),
    )
    continuation = SeriesCursor(created_at=last.created_at, series=last.id) if last else None
    return OwnerPage(items=[FollowedSeries(**row) for row in rows], next_cursor=continuation)


def remove(connection: Connection, user_id: UUID, series: str) -> None:
    """Remove only the caller's followed series, even after catalog removal."""
    row = connection.execute(
        "DELETE FROM followed_series WHERE user_id = %s AND series = %s RETURNING series",
        (user_id, series),
    ).fetchone()
    if row is None:
        raise AdmissionMissing("followed series unavailable")
