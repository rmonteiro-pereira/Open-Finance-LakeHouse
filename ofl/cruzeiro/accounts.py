"""Transactional account identity, authorization and erasure."""

import hmac
from contextlib import contextmanager
from typing import Literal
from uuid import UUID, uuid4

from psycopg import Connection
from psycopg.pq import TransactionStatus
from psycopg.rows import dict_row
from pydantic import BaseModel, ConfigDict

from .audit import AuditDetail, AuditEvent, write_event
from .config import CruzeiroSettings
from .identity import Identity
from .keys import require_read_committed
from .pagination import OwnerCursor, OwnerPage, owner_rows

Role = Literal["member", "owner"]
Status = Literal["pending", "active", "suspended", "refused", "deleted"]


class AdmissionDenied(ValueError):
    """The current account cannot perform this admission operation."""


class AdmissionMissing(AdmissionDenied):
    """The requested account or object does not exist."""


class AdmissionConflict(ValueError):
    """The requested transition has already occurred or is temporarily unavailable."""


class Person(BaseModel):
    """Expose account data without credentials or unrelated token claims."""

    model_config = ConfigDict(frozen=True)
    id: UUID
    keycloak_subject: str
    email: str
    name: str
    role: Role
    status: Status


@contextmanager
def account_transaction(connection: Connection, *people: UUID):
    """Serialize admission before taking the same person locks as key lifecycle calls."""
    if connection.autocommit and connection.info.transaction_status == TransactionStatus.IDLE:
        raise ValueError("admission changes require a caller-owned transaction")
    require_read_committed(connection)
    with connection.transaction():
        connection.execute("SELECT pg_advisory_xact_lock(736872916422)")
        for identifier in sorted(set(people), key=str):
            connection.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (str(identifier),)
            )
        yield


def person(connection: Connection, identifier: UUID) -> Person:
    """Read the current account or reject an unknown identifier."""
    with connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute("SELECT * FROM users WHERE id = %s", (identifier,))
        row = cursor.fetchone()
    if row is None:
        raise AdmissionMissing("account unavailable")
    return Person(**row)


def require_owner(connection: Connection, identifier: UUID) -> None:
    """Recheck the acting owner's current role after acquiring admission locks."""
    actor = person(connection, identifier)
    if actor.role != "owner" or actor.status != "active":
        raise AdmissionDenied("active owner required")


def record(
    connection: Connection,
    actor: UUID,
    action: str,
    target: UUID,
    request_id: UUID,
    *,
    detail: AuditDetail | None = None,
) -> None:
    """Record an admission change on its existing transaction."""
    write_event(
        connection,
        AuditEvent(
            actor_id=actor, action=action, target_id=target, request_id=request_id, detail=detail
        ),
    )


def require_identity(account: Person, identity: Identity) -> None:
    """Bind a fresh verified identity to the account used by an operation."""
    if (
        account.keycloak_subject != identity.subject
        or not identity.email_verified
        or not identity.email
    ):
        raise AdmissionDenied("matching verified email required")
    if account.status in {"suspended", "deleted"}:
        raise AdmissionDenied("account unavailable")


def sign_in(
    connection: Connection, identity: Identity, settings: CruzeiroSettings, *, request_id: UUID
) -> Person:
    """Refresh identity and grant active ownership from the verified realm role."""
    require_read_committed(connection)
    subject_hash = hmac.digest(
        settings.key_pepper.get_secret_value().encode(),
        b"cruzeiro:refusal:v1\x00" + identity.subject.encode(),
        "sha256",
    )
    row = connection.execute(
        "SELECT id, refusal_subject_hash FROM users WHERE keycloak_subject = %s",
        (identity.subject,),
    ).fetchone()
    if row:
        account = person(connection, row[0])
        if account.status == "deleted":
            raise AdmissionDenied("account unavailable")
        if (
            account.email == identity.email
            and account.name == identity.name
            and not (identity.owner and (account.role != "owner" or account.status != "active"))
            and row[1] == subject_hash
        ):
            return account
    return _refresh_identity(connection, identity, subject_hash, request_id=request_id)


def _refresh_identity(
    connection: Connection,
    identity: Identity,
    subject_hash: bytes,
    *,
    request_id: UUID,
) -> Person:
    with account_transaction(connection):
        row = connection.execute(
            "SELECT id, refusal_subject_hash FROM users WHERE keycloak_subject = %s",
            (identity.subject,),
        ).fetchone()
        identifier = row[0] if row else uuid4()
        with account_transaction(connection, identifier):
            if row:
                account = person(connection, identifier)
                if account.status == "deleted":
                    raise AdmissionDenied("account unavailable")
                grant_owner = identity.owner and (
                    account.role != "owner" or account.status != "active"
                )
                if (
                    row[1] == subject_hash
                    and account.email == identity.email
                    and account.name == identity.name
                    and not grant_owner
                ):
                    return account
                connection.execute(
                    "UPDATE users SET email = %s, name = %s, refusal_subject_hash = %s WHERE id = %s",
                    (identity.email, identity.name, subject_hash, identifier),
                )
                if grant_owner:
                    connection.execute(
                        "UPDATE users SET role = 'owner', status = 'active' WHERE id = %s",
                        (identifier,),
                    )
                action = "account.owner_granted" if grant_owner else "account.refresh"
            else:
                role = "owner" if identity.owner else "member"
                status = "active" if identity.owner else "pending"
                connection.execute(
                    "INSERT INTO users(id, keycloak_subject, email, name, role, status, refusal_subject_hash) VALUES (%s, %s, %s, %s, %s, %s, %s)",
                    (
                        identifier,
                        identity.subject,
                        identity.email,
                        identity.name,
                        role,
                        status,
                        subject_hash,
                    ),
                )
                action = "account.owner_granted" if identity.owner else "account.create"
            record(connection, identifier, action, identifier, request_id)
            return person(connection, identifier)


def change_user(
    connection: Connection,
    actor_id: UUID,
    user_id: UUID,
    *,
    role: Role,
    status: Literal["active", "suspended"],
    request_id: UUID,
) -> Person:
    """Change a user's role and availability, preserving the database's last owner rule."""
    if role not in {"member", "owner"} or status not in {"active", "suspended"}:
        raise ValueError("unsupported account transition")
    with account_transaction(connection, actor_id, user_id):
        require_owner(connection, actor_id)
        account = person(connection, user_id)
        if account.status not in {"active", "suspended"}:
            raise AdmissionDenied("account must be admitted first")
        if account.role == role and account.status == status:
            return account
        connection.execute(
            "UPDATE users SET role = %s, status = %s WHERE id = %s", (role, status, user_id)
        )
        detail = AuditDetail(
            role_from=account.role,
            role_to=role,
            status_from=account.status,
            status_to=status,
        )
        record(connection, actor_id, "account.change", user_id, request_id, detail=detail)
        return person(connection, user_id)


def delete_account(connection: Connection, user_id: UUID, *, request_id: UUID) -> None:
    """Erase one's account and request reasons and revoke every key atomically."""
    with account_transaction(connection, user_id):
        if person(connection, user_id).status == "deleted":
            raise AdmissionDenied("account unavailable")
        connection.execute(
            "INSERT INTO refusal_waits(subject_hash, can_request_at) "
            "SELECT u.refusal_subject_hash, max(r.decided_at) + interval '30 days' "
            "FROM users u JOIN access_requests r ON r.user_id = u.id "
            "WHERE u.id = %s AND r.status = 'refused' AND u.refusal_subject_hash IS NOT NULL "
            "GROUP BY u.refusal_subject_hash HAVING max(r.decided_at) + interval '30 days' > clock_timestamp() "
            "ON CONFLICT (subject_hash) DO UPDATE SET can_request_at = greatest(refusal_waits.can_request_at, excluded.can_request_at)",
            (user_id,),
        )
        connection.execute(
            "UPDATE users SET keycloak_subject = %s, email = '', name = '', refusal_subject_hash = NULL, status = 'deleted' WHERE id = %s",
            (str(uuid4()), user_id),
        )
        connection.execute(
            "UPDATE api_keys SET name = 'Deleted account', revoked_at = coalesce(revoked_at, clock_timestamp()) WHERE user_id = %s",
            (user_id,),
        )
        connection.execute("UPDATE invites SET email = NULL WHERE used_by = %s", (user_id,))
        connection.execute("UPDATE access_requests SET reason = '' WHERE user_id = %s", (user_id,))
        record(connection, user_id, "account.delete", user_id, request_id)


def list_users(
    connection: Connection, actor_id: UUID, *, cursor: OwnerCursor | None = None, limit: int = 200
) -> OwnerPage[Person]:
    """List people in creation order for a currently active owner."""
    with account_transaction(connection, actor_id):
        require_owner(connection, actor_id)
        rows, continuation = owner_rows(
            connection,
            "SELECT id, keycloak_subject, email, name, role, status, created_at FROM users WHERE true",
            cursor,
            limit,
        )
        return OwnerPage[Person](items=[Person(**row) for row in rows], next_cursor=continuation)
