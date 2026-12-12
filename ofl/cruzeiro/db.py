"""Numbered migrations executed by a separate database owner."""

import hashlib
from importlib.resources import files

import psycopg
from psycopg import sql


def migrate(database_url: str, *, serving_role: str = "cruzeiro_serving") -> list[str]:
    """Apply migrations atomically and restrict a pre-provisioned serving role."""
    with psycopg.connect(database_url) as connection:
        connection.execute("SELECT pg_advisory_xact_lock(736872916421)")
        _check_roles(connection, serving_role)
        connection.execute(
            "CREATE TABLE IF NOT EXISTS cruzeiro_migrations "
            "(name text PRIMARY KEY, sha256 text NOT NULL, applied_at timestamptz "
            "NOT NULL DEFAULT clock_timestamp())"
        )
        applied = dict(connection.execute("SELECT name, sha256 FROM cruzeiro_migrations"))
        installed = []
        for path in sorted(
            files("ofl.cruzeiro").joinpath("migrations").iterdir(), key=lambda path: path.name
        ):
            if path.name.endswith(".sql"):
                source = path.read_text()
                checksum = hashlib.sha256(source.encode()).hexdigest()
                if path.name in applied:
                    if applied[path.name] != checksum:
                        raise ValueError("applied migration checksum mismatch: " + path.name)
                    continue
                connection.execute(source)
                connection.execute(
                    "INSERT INTO cruzeiro_migrations(name, sha256) VALUES (%s, %s)",
                    (path.name, checksum),
                )
                installed.append(path.name)
        _grant_serving(connection, serving_role)
        return installed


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
    connection.execute(
        sql.SQL("REVOKE ALL ON ALL TABLES IN SCHEMA {} FROM PUBLIC, {}").format(
            sql.Identifier(schema), role
        )
    )
    connection.execute(
        sql.SQL("REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA {} FROM PUBLIC, {}").format(
            sql.Identifier(schema), role
        )
    )
    connection.execute(
        sql.SQL(
            "GRANT SELECT, INSERT, UPDATE ON users, access_requests, invites, api_keys TO {}"
        ).format(role)
    )
    connection.execute(
        sql.SQL("GRANT SELECT, INSERT, UPDATE, DELETE ON rate_windows TO {}").format(role)
    )
    connection.execute(sql.SQL("GRANT SELECT, INSERT ON audit_log TO {}").format(role))
