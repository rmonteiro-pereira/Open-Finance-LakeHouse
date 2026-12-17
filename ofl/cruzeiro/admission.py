"""Access request creation and single-decision owner review."""

from datetime import datetime
from uuid import UUID, uuid4

from psycopg import Connection
from pydantic import BaseModel, ConfigDict, Field

from .accounts import (
    AdmissionConflict,
    AdmissionDenied,
    AdmissionMissing,
    account_transaction,
    delete_account,
    person,
    record,
    require_identity,
    require_owner,
)
from .audit import AuditDetail
from .identity import Identity
from .pagination import OwnerCursor, OwnerPage, owner_rows


class AccessRequest(BaseModel):
    """Validate the reason supplied at the admission boundary."""

    model_config = ConfigDict(frozen=True, hide_input_in_errors=True, str_strip_whitespace=True)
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
        wait = refusal_wait(connection, user_id)
        if blocked or wait:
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
    request_id: UUID,
) -> None:
    """Approve or refuse exactly once and change the applicant in the same transaction."""
    with account_transaction(connection):
        row = connection.execute(
            "SELECT user_id, status FROM access_requests WHERE id = %s", (identifier,)
        ).fetchone()
        if row is None:
            raise AdmissionMissing("request unavailable")
        user_id, previous_status = row
        with account_transaction(connection, actor_id, user_id):
            require_owner(connection, actor_id)
            if previous_status != "pending":
                raise AdmissionConflict("request already decided")
            applicant = person(connection, user_id)
            if applicant.status in {"suspended", "deleted", "active"}:
                raise AdmissionDenied("applicant unavailable")
            status = "approved" if approve else "refused"
            connection.execute(
                "UPDATE access_requests SET status = %s, decided_by = %s, decided_at = clock_timestamp() WHERE id = %s",
                (status, actor_id, identifier),
            )
            if approve:
                connection.execute("UPDATE users SET status = 'active' WHERE id = %s", (user_id,))
            else:
                connection.execute("UPDATE users SET status = 'refused' WHERE id = %s", (user_id,))
            # The granted role is recorded only for an approval; an applicant who holds the owner role keeps it.
            detail = AuditDetail(applicant_id=user_id, role=applicant.role if approve else None)
            record(connection, actor_id, "request." + status, identifier, request_id, detail=detail)


class PendingRequest(BaseModel):
    """Expose a pending applicant's identity and reason to an owner."""

    id: UUID
    user_id: UUID
    name: str
    email: str
    reason: str
    created_at: datetime


def list_requests(
    connection: Connection, actor_id: UUID, *, cursor: OwnerCursor | None = None, limit: int = 200
) -> OwnerPage[PendingRequest]:
    """List pending applications in stable creation order for an active owner."""
    with account_transaction(connection, actor_id):
        require_owner(connection, actor_id)
        rows, continuation = owner_rows(
            connection,
            "SELECT * FROM (SELECT r.id, r.user_id, u.name, u.email, r.reason, r.created_at "
            "FROM access_requests r JOIN users u ON u.id = r.user_id "
            "WHERE r.status = 'pending' AND u.status = 'pending') pending WHERE true",
            cursor,
            limit,
        )
        return OwnerPage[PendingRequest](
            items=[PendingRequest(**row) for row in rows], next_cursor=continuation
        )


def cleanup_refused(connection: Connection, *, request_id: UUID) -> int:
    """Delete old refusals and erase refused people who have no remaining history."""
    with account_transaction(connection):
        connection.execute("DELETE FROM refusal_waits WHERE can_request_at <= clock_timestamp()")
        rows = connection.execute(
            "DELETE FROM access_requests WHERE status = 'refused' AND decided_at < statement_timestamp() - interval '90 days' RETURNING user_id, id"
        ).fetchall()
        for user_id, identifier in rows:
            record(connection, user_id, "request.cleanup", identifier, request_id)
        for user_id in sorted({row[0] for row in rows}, key=str):
            history = connection.execute(
                "SELECT 1 FROM users u WHERE u.id = %s AND u.status = 'refused' "
                "AND NOT EXISTS (SELECT 1 FROM access_requests WHERE user_id = u.id) "
                "AND NOT EXISTS (SELECT 1 FROM api_keys WHERE user_id = u.id) "
                "AND NOT EXISTS (SELECT 1 FROM invites WHERE used_by = u.id)",
                (user_id,),
            ).fetchone()
            if history:
                delete_account(connection, user_id, request_id=request_id)
        return len(rows)


def refusal_wait(connection: Connection, user_id: UUID) -> datetime | None:
    """Read a surviving subject cooldown without retaining its former account identifier."""
    row = connection.execute(
        "SELECT w.can_request_at FROM refusal_waits w JOIN users u ON u.refusal_subject_hash = w.subject_hash "
        "WHERE u.id = %s AND w.can_request_at > clock_timestamp()",
        (user_id,),
    ).fetchone()
    return row[0] if row else None
