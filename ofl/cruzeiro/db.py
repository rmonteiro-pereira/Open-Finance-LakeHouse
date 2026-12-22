"""Numbered migrations executed by a separate database owner."""

import hashlib
from importlib.resources import files

import psycopg
from psycopg import sql


def migrate(database_url: str, *, serving_role: str = "cruzeiro_serving") -> list[str]:
    """Apply migrations atomically and restrict a pre-provisioned serving role."""
    with psycopg.connect(database_url) as connection:
        _pin_schema(connection)
        connection.execute("SELECT pg_advisory_xact_lock(736872916421)")
        _check_roles(connection, serving_role)
        _check_schema(connection)
        connection.execute(
            "CREATE TABLE IF NOT EXISTS cruzeiro_migrations "
            "(ordinal bigint GENERATED ALWAYS AS IDENTITY UNIQUE, name text PRIMARY KEY, sha256 text NOT NULL, applied_at timestamptz "
            "NOT NULL DEFAULT clock_timestamp())"
        )
        inventory = _migration_inventory()
        applied = list(
            connection.execute("SELECT name, sha256 FROM cruzeiro_migrations ORDER BY ordinal")
        )
        expected = [(name, checksum) for name, checksum, _ in inventory]
        if applied != expected[: len(applied)]:
            raise ValueError("applied migrations must be an exact checksum-matching prefix")
        installed = []
        for name, checksum, source in inventory[len(applied) :]:
            connection.execute(source)
            connection.execute(
                "INSERT INTO cruzeiro_migrations(name, sha256) VALUES (%s, %s)", (name, checksum)
            )
            installed.append(name)
        _grant_serving(connection, serving_role)
        return installed


def _pin_schema(connection: psycopg.Connection) -> None:
    schema = connection.execute("SELECT current_schema()").fetchone()[0]
    if schema is None:
        raise ValueError("migration requires a current schema")
    connection.execute("SELECT set_config('search_path', quote_ident(%s), true)", (schema,))


def _check_roles(connection: psycopg.Connection, serving_role: str) -> None:
    role = connection.execute(
        "SELECT rolsuper, rolcreatedb, rolcreaterole, rolreplication, rolbypassrls, current_user = rolname "
        "FROM pg_roles WHERE rolname = %s",
        (serving_role,),
    ).fetchone()
    if role is None or any(role):
        raise ValueError("serving role must exist, be unprivileged and differ from migration role")
    memberships = connection.execute(
        "SELECT 1 FROM pg_auth_members m JOIN pg_roles r ON r.oid = m.member "
        "WHERE r.rolname = %s LIMIT 1",
        (serving_role,),
    ).fetchone()
    if memberships:
        raise ValueError("serving role must not inherit other roles")


def _grant_serving(connection: psycopg.Connection, serving_role: str) -> None:
    schema = connection.execute("SELECT current_schema()").fetchone()[0]
    database = connection.execute("SELECT current_database()").fetchone()[0]
    role = sql.Identifier(serving_role)
    connection.execute(
        sql.SQL("REVOKE CREATE, TEMP ON DATABASE {} FROM PUBLIC, {}").format(
            sql.Identifier(database), role
        )
    )
    connection.execute(
        sql.SQL("REVOKE ALL ON SCHEMA {} FROM PUBLIC, {}").format(sql.Identifier(schema), role)
    )
    connection.execute(
        sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(sql.Identifier(schema), role)
    )
    for table in (
        "users",
        "access_requests",
        "invites",
        "api_keys",
        "rate_windows",
        "key_daily_usage",
        "audit_log",
        "cruzeiro_migrations",
        "admission_state",
        "refusal_waits",
        "followed_series",
        "saved_comparisons",
    ):
        connection.execute(
            sql.SQL("REVOKE ALL ON {} FROM PUBLIC, {}").format(sql.Identifier(table), role)
        )
    for function in (
        "preserve_invite_use",
        "preserve_key_revocation",
        "lock_admission",
        "preserve_account",
        "preserve_request_decision",
        "preserve_refusal_delete",
        "erase_unused_invites",
        "erase_saved_items",
    ):
        connection.execute(
            sql.SQL("REVOKE EXECUTE ON FUNCTION {}() FROM PUBLIC, {}").format(
                sql.Identifier(function), role
            )
        )
    connection.execute(
        sql.SQL("GRANT SELECT ON users, access_requests, invites TO {}").format(role)
    )
    for table, insert_columns, update_columns in (
        (
            "users",
            "id, keycloak_subject, email, name, role, status, refusal_subject_hash",
            "keycloak_subject, email, name, role, status, refusal_subject_hash",
        ),
        ("access_requests", "id, user_id, reason", "reason, status, decided_by, decided_at"),
        (
            "invites",
            "id, token_hash, email, created_by, created_at, expires_at",
            "used_at, used_by, revoked_at, email",
        ),
    ):
        connection.execute(
            sql.SQL("GRANT INSERT ({}) ON {} TO {}").format(
                sql.SQL(insert_columns), sql.Identifier(table), role
            )
        )
        connection.execute(
            sql.SQL("GRANT UPDATE ({}) ON {} TO {}").format(
                sql.SQL(update_columns), sql.Identifier(table), role
            )
        )
    connection.execute(
        sql.SQL("GRANT SELECT, INSERT, DELETE ON followed_series, saved_comparisons TO {}").format(
            role
        )
    )
    connection.execute(sql.SQL("GRANT DELETE ON access_requests TO {}").format(role))
    connection.execute(sql.SQL("GRANT SELECT, INSERT ON api_keys TO {}").format(role))
    connection.execute(
        sql.SQL(
            "GRANT UPDATE (name, revoked_at, expires_at, last_used_at, requests_per_minute, requests_per_day, files_per_hour) ON api_keys TO {}"
        ).format(role)
    )
    connection.execute(
        sql.SQL("GRANT SELECT, INSERT, UPDATE, DELETE ON rate_windows TO {}").format(role)
    )
    connection.execute(sql.SQL("GRANT SELECT, INSERT ON audit_log TO {}").format(role))
    connection.execute(
        sql.SQL("GRANT SELECT, INSERT, UPDATE, DELETE ON refusal_waits TO {}").format(role)
    )
    _grant_usage_write(connection, role)


def _grant_usage_write(connection: psycopg.Connection, role: sql.Identifier) -> None:
    signature = sql.SQL("record_key_usage(text, date, text, text, boolean)")
    connection.execute(sql.SQL("REVOKE ALL ON FUNCTION {} FROM PUBLIC, {}").format(signature, role))
    connection.execute(sql.SQL("GRANT EXECUTE ON FUNCTION {} TO {}").format(signature, role))


def _check_schema(connection: psycopg.Connection) -> None:
    tables = {
        row[0]
        for row in connection.execute(
            "SELECT tablename FROM pg_tables WHERE schemaname = current_schema()"
        )
    }
    if tables and "cruzeiro_migrations" not in tables:
        raise ValueError("nonempty schema has no cruzeiro_migrations table")


def _migration_inventory() -> list[tuple[str, str, str]]:
    paths = [
        path
        for path in files("ofl.cruzeiro").joinpath("migrations").iterdir()
        if path.name.endswith(".sql")
    ]
    numbered = []
    for path in paths:
        number, separator, _ = path.name.partition("_")
        if not separator or not number.isdigit():
            raise ValueError("migration filename needs a numeric prefix: " + path.name)
        numbered.append((int(number), path))
    if len({number for number, _ in numbered}) != len(numbered):
        raise ValueError("migration numbers must be unique")
    inventory = []
    for _, path in sorted(numbered, key=lambda item: item[0]):
        source = path.read_text()
        inventory.append((path.name, hashlib.sha256(source.encode()).hexdigest(), source))
    return inventory
