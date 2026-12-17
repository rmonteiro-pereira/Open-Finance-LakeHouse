"""Owner-authorized key administration and audit reads."""

from uuid import UUID

from psycopg import Connection
from psycopg.rows import dict_row

from .accounts import account_transaction, require_owner
from .audit import AuditEvent, AuditInfo, write_event
from .keys import KeyInfo, KeyLimits, KeyUnavailable
from .pagination import KeyCursor, OwnerCursor, OwnerPage, owner_rows


class HeldKey(KeyInfo):
    """Expose safe key metadata together with its holder's name and email."""

    holder_name: str
    holder_email: str


def list_owner_keys(
    connection: Connection, actor_id: UUID, *, cursor: KeyCursor | None = None, limit: int = 200
) -> OwnerPage[HeldKey]:
    """List every key and its holder without selecting a digest."""
    columns = ", ".join("k." + field for field in KeyInfo.model_fields)
    with account_transaction(connection, actor_id):
        require_owner(connection, actor_id)
        query = (
            "SELECT * FROM (SELECT "
            + columns
            + ", u.name AS holder_name, u.email AS holder_email FROM api_keys k JOIN users u ON u.id = k.user_id) held WHERE true"
        )
        rows, continuation = owner_rows(connection, query, cursor, limit)
        return OwnerPage[HeldKey](items=[HeldKey(**row) for row in rows], next_cursor=continuation)


def change_limits(
    connection: Connection, actor_id: UUID, identifier: str, limits: KeyLimits, *, request_id: UUID
) -> KeyInfo:
    """Change an unexpired, unrevoked key's quotas and audit the owner atomically."""
    with account_transaction(connection, actor_id):
        require_owner(connection, actor_id)
        columns = ", ".join(KeyInfo.model_fields)
        with connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute(
                "UPDATE api_keys SET requests_per_minute = %s, requests_per_day = %s, files_per_hour = %s "
                "WHERE id = %s AND revoked_at IS NULL AND expires_at > clock_timestamp() RETURNING "
                + columns,
                (
                    limits.requests_per_minute,
                    limits.requests_per_day,
                    limits.files_per_hour,
                    identifier,
                ),
            )
            row = cursor.fetchone()
        if row is None:
            raise KeyUnavailable("key unavailable")
        write_event(
            connection,
            AuditEvent(
                actor_id=actor_id, action="key.limits", target_id=identifier, request_id=request_id
            ),
        )
        return KeyInfo(**row)


def list_audit(
    connection: Connection, actor_id: UUID, *, cursor: OwnerCursor | None = None, limit: int = 200
) -> OwnerPage[AuditInfo]:
    """Read audit events in newest-first order for a currently active owner."""
    with account_transaction(connection, actor_id):
        require_owner(connection, actor_id)
        rows, continuation = owner_rows(
            connection,
            "SELECT * FROM (SELECT id, actor_id, action, target_id, request_id, result, detail, occurred_at, occurred_at AS created_at FROM audit_log) events WHERE true",
            cursor,
            limit,
            descending=True,
        )
        return OwnerPage[AuditInfo](
            items=[AuditInfo(**row) for row in rows], next_cursor=continuation
        )
