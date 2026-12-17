"""Structured audit events without arbitrary payloads or personal data."""

from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID, uuid4

from psycopg import Connection
from psycopg.pq import TransactionStatus
from psycopg.types.json import Jsonb
from pydantic import BaseModel, ConfigDict, Field

Role = Literal["member", "owner"]
Availability = Literal["active", "suspended"]


class AuditDetail(BaseModel):
    """Ids and role or status names that say what an event changed, without any personal data."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    applicant_id: UUID | None = None
    role: Role | None = None
    role_from: Role | None = None
    role_to: Role | None = None
    status_from: Availability | None = None
    status_to: Availability | None = None


class AuditEvent(BaseModel):
    """Identify an actor and target without accepting tokens or free-form detail."""

    model_config = ConfigDict(frozen=True, hide_input_in_errors=True)
    actor_id: UUID
    action: str = Field(pattern=r"^[a-z][a-z_.]{0,63}$")
    target_id: UUID | Annotated[str, Field(pattern=r"^[a-zA-Z0-9]{12}$")]
    request_id: UUID
    result: Literal["success", "denied", "failure"] = "success"
    detail: AuditDetail | None = None


def write_event(connection: Connection, event: AuditEvent) -> None:
    """Insert an event in the caller's transaction; propagate every failure."""
    if connection.autocommit and connection.info.transaction_status == TransactionStatus.IDLE:
        raise ValueError("audit events require a caller-owned transaction")
    values = [
        uuid4(),
        event.actor_id,
        event.action,
        str(event.target_id),
        event.request_id,
        event.result,
    ]
    columns = "id, actor_id, action, target_id, request_id, result"
    # The detail column is written only when there is detail, so events without it work on a schema that predates the column.
    if event.detail:
        columns += ", detail"
        values.append(Jsonb(event.detail.model_dump(mode="json", exclude_none=True)))
    placeholders = ", ".join(["%s"] * len(values))
    connection.execute(f"INSERT INTO audit_log({columns}) VALUES ({placeholders})", values)  # noqa: S608


class AuditInfo(AuditEvent):
    """Expose the stored event identifier and database timestamp."""

    id: UUID
    occurred_at: datetime
    # Read back as stored: only the keys that were set, so a reply never carries empty fields.
    detail: dict[str, str] | None = None
