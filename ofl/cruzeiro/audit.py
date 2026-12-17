"""Structured audit events without arbitrary payloads or personal data."""

from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID, uuid4

from psycopg import Connection
from psycopg.pq import TransactionStatus
from psycopg.types.json import Jsonb
from pydantic import BaseModel, ConfigDict, Field, model_serializer

Role = Literal["member", "owner"]
Availability = Literal["active", "suspended"]


class AuditDetail(BaseModel):
    """Ids and role or status names that say what an event changed, without any personal data.

    On an approval, `role` is the role the applicant holds once approved.
    On an account change, `role_from`, `role_to`, `status_from` and `status_to` are the values before and after.
    Unset fields are left out of the stored row and of the reply.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")
    applicant_id: UUID | None = None
    role: Role | None = None
    role_from: Role | None = None
    role_to: Role | None = None
    status_from: Availability | None = None
    status_to: Availability | None = None

    @model_serializer(mode="wrap")
    def _without_unset(self, handler):
        """Drop unset fields so a reply never carries empty keys."""
        return {key: value for key, value in handler(self).items() if value is not None}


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
    detail = (
        Jsonb(event.detail.model_dump(mode="json", exclude_none=True)) if event.detail else None
    )
    connection.execute(
        "INSERT INTO audit_log(id, actor_id, action, target_id, request_id, result, detail) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s)",
        (
            uuid4(),
            event.actor_id,
            event.action,
            str(event.target_id),
            event.request_id,
            event.result,
            detail,
        ),
    )


class AuditInfo(AuditEvent):
    """Expose the stored event identifier and database timestamp."""

    id: UUID
    occurred_at: datetime
