"""Structured audit events without arbitrary payloads or personal data."""

from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID, uuid4

from psycopg import Connection
from psycopg.pq import TransactionStatus
from pydantic import BaseModel, ConfigDict, Field

from .pagination import OwnerCursor, OwnerPage, owner_rows


class AuditEvent(BaseModel):
    """Identify an actor and target without accepting tokens or free-form detail."""

    model_config = ConfigDict(frozen=True, hide_input_in_errors=True)
    actor_id: UUID
    action: str = Field(pattern=r"^[a-z][a-z_.]{0,63}$")
    target_id: UUID | Annotated[str, Field(pattern=r"^[a-zA-Z0-9]{12}$")]
    request_id: UUID
    result: Literal["success", "denied", "failure"] = "success"


def write_event(connection: Connection, event: AuditEvent) -> None:
    """Insert an event in the caller's transaction; propagate every failure."""
    if connection.autocommit and connection.info.transaction_status == TransactionStatus.IDLE:
        raise ValueError("audit events require a caller-owned transaction")
    connection.execute(
        "INSERT INTO audit_log(id, actor_id, action, target_id, request_id, result) "
        "VALUES (%s, %s, %s, %s, %s, %s)",
        (
            uuid4(),
            event.actor_id,
            event.action,
            str(event.target_id),
            event.request_id,
            event.result,
        ),
    )


class AuditInfo(AuditEvent):
    """Expose the stored event identifier and database timestamp."""

    id: UUID
    occurred_at: datetime


def list_audit(
    connection: Connection, actor_id: UUID, *, cursor: OwnerCursor | None = None, limit: int = 200
) -> OwnerPage[AuditInfo]:
    """Read audit events in stable creation order for a currently active owner."""
    from .accounts import account_transaction, require_owner  # noqa: PLC0415

    with account_transaction(connection, actor_id):
        require_owner(connection, actor_id)
        rows, continuation = owner_rows(
            connection,
            "SELECT * FROM (SELECT id, actor_id, action, target_id, request_id, result, occurred_at, occurred_at AS created_at FROM audit_log) events WHERE true",
            cursor,
            limit,
        )
        return OwnerPage[AuditInfo](
            items=[AuditInfo(**row) for row in rows], next_cursor=continuation
        )
