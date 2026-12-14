"""Personal comparison definitions with relative periods and ordered series."""

from datetime import datetime
from typing import Literal
from uuid import UUID, uuid4

from psycopg import Connection
from psycopg.rows import dict_row
from pydantic import BaseModel, ConfigDict, Field, field_validator

from .accounts import AdmissionConflict, AdmissionMissing
from .pagination import OwnerCursor, OwnerPage, owner_rows

MAX_SAVED_COMPARISONS = 50


class ComparisonRequest(BaseModel):
    """Validate a named comparison without storing observations or extra fields."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    name: str = Field(min_length=1, max_length=120)
    series: list[str] = Field(min_length=1, max_length=10)
    period: Literal["all", "2y", "1y", "6m"]
    mode: Literal["base_100", "percent_change"]

    @field_validator("name")
    @classmethod
    def nonblank_name(cls, value: str) -> str:
        """Require a visible name while preserving the submitted text."""
        if not value.strip():
            raise ValueError("comparison name must not be blank")
        if "\x00" in value:
            # PostgreSQL text cannot hold this character, so the insert would look like an outage.
            raise ValueError("comparison name must not contain a zero byte")
        return value

    @field_validator("series")
    @classmethod
    def unique_series(cls, value: list[str]) -> list[str]:
        """Preserve series order and reject duplicate keys."""
        if len(set(value)) != len(value):
            raise ValueError("comparison series must be unique")
        return value


class SavedComparison(ComparisonRequest):
    """Expose a stored comparison without its owner's identifier."""

    id: UUID
    created_at: datetime


def add(connection: Connection, user_id: UUID, request: ComparisonRequest) -> SavedComparison:
    """Save a definition under the caller's account mutation lock."""
    count = connection.execute(
        "SELECT count(*) FROM saved_comparisons WHERE user_id = %s", (user_id,)
    ).fetchone()[0]
    if count >= MAX_SAVED_COMPARISONS:
        raise AdmissionConflict("saved comparison limit reached")
    with connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute(
            "INSERT INTO saved_comparisons(id, user_id, name, series, period, mode) "
            "VALUES (%s, %s, %s, %s, %s, %s) RETURNING id, name, series, period, mode, created_at",
            (uuid4(), user_id, request.name, request.series, request.period, request.mode),
        )
        return SavedComparison(**cursor.fetchone())


def list_saved(
    connection: Connection, user_id: UUID, *, cursor: OwnerCursor | None = None, limit: int = 1000
) -> OwnerPage[SavedComparison]:
    """List only the caller's definitions, oldest first."""
    rows, continuation = owner_rows(
        connection,
        "SELECT id, name, series, period, mode, created_at FROM saved_comparisons WHERE user_id = %s",
        cursor,
        limit,
        parameters=(user_id,),
    )
    return OwnerPage(items=[SavedComparison(**row) for row in rows], next_cursor=continuation)


def remove(connection: Connection, user_id: UUID, identifier: UUID) -> None:
    """Remove a caller-owned comparison without revealing foreign identifiers."""
    row = connection.execute(
        "DELETE FROM saved_comparisons WHERE user_id = %s AND id = %s RETURNING id",
        (user_id, identifier),
    ).fetchone()
    if row is None:
        raise AdmissionMissing("saved comparison unavailable")
