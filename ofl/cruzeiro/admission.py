"""Access request creation and single-decision owner review."""

from typing import Literal
from uuid import UUID, uuid4

from psycopg import Connection
from pydantic import BaseModel, ConfigDict, Field

from .accounts import (
    AdmissionConflict,
    AdmissionDenied,
    account_transaction,
    person,
    record,
    require_identity,
    require_owner,
)
from .identity import Identity


class AccessRequest(BaseModel):
    """Validate the reason supplied at the admission boundary."""

    model_config = ConfigDict(frozen=True, hide_input_in_errors=True)
    reason: str = Field(min_length=1, max_length=1000)


def request_access(
    connection: Connection,
    user_id: UUID,
    identity: Identity,
    request: AccessRequest,
    *,
    request_id: UUID,
) -> UUID:
    """Open one pending request, waiting thirty days after the latest refusal."""
    with account_transaction(connection, user_id):
        account = person(connection, user_id)
        require_identity(account, identity)
        if account.status == "active":
            raise AdmissionDenied("active accounts cannot request admission")
        blocked = connection.execute(
            "SELECT 1 FROM access_requests WHERE user_id = %s AND (status = 'pending' OR "
            "(status = 'refused' AND decided_at > clock_timestamp() - interval '30 days'))",
            (user_id,),
        ).fetchone()
        if blocked:
            raise AdmissionConflict("request pending or refusal cooldown active")
        identifier = uuid4()
        connection.execute(
            "INSERT INTO access_requests(id, user_id, reason) VALUES (%s, %s, %s)",
            (identifier, user_id, request.reason),
        )
        connection.execute("UPDATE users SET status = 'pending' WHERE id = %s", (user_id,))
        record(connection, user_id, "request.create", identifier, request_id)
        return identifier


def decide_request(
    connection: Connection,
    actor_id: UUID,
    identifier: UUID,
    *,
    approve: bool,
    role: Literal["reader", "member"] = "reader",
    request_id: UUID,
) -> None:
    """Approve or refuse exactly once and change the applicant in the same transaction."""
    if role not in {"reader", "member"}:
        raise ValueError("admission role must be reader or member")
    with account_transaction(connection):
        row = connection.execute(
            "SELECT user_id, status FROM access_requests WHERE id = %s", (identifier,)
        ).fetchone()
        if row is None:
            raise AdmissionConflict("request unavailable")
        user_id, previous_status = row
        with account_transaction(connection, actor_id, user_id):
            require_owner(connection, actor_id)
            if previous_status != "pending":
                raise AdmissionConflict("request already decided")
            if person(connection, user_id).status in {"suspended", "deleted", "active"}:
                raise AdmissionDenied("applicant unavailable")
            status = "approved" if approve else "refused"
            connection.execute(
                "UPDATE access_requests SET status = %s, decided_by = %s, decided_at = clock_timestamp() WHERE id = %s",
                (status, actor_id, identifier),
            )
            if approve:
                connection.execute(
                    "UPDATE users SET role = %s, status = 'active' WHERE id = %s", (role, user_id)
                )
            else:
                connection.execute("UPDATE users SET status = 'refused' WHERE id = %s", (user_id,))
            record(connection, actor_id, "request." + status, identifier, request_id)
