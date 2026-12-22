# ruff: noqa: PLR2004
"""Stored comparison constraints, restricted grants and additive migration upgrades."""

from uuid import uuid4

import psycopg
import pytest

from ofl.cruzeiro import db
from ofl.cruzeiro.keys import KeyRequest, create


@pytest.mark.parametrize(
    "field,value",
    [
        ("name", ""),
        ("name", "x" * 121),
        ("series", []),
        ("series", [str(index) for index in range(11)]),
        ("series", ["selic", None]),
        ("period", "3y"),
        ("mode", "absolute"),
    ],
)
def test_saved_constraints(store, owner, field, value):
    fields = {"name": "Rates", "series": ["selic"], "period": "all", "mode": "base_100"} | {
        field: value
    }
    with pytest.raises(psycopg.errors.CheckViolation), store.connect(migration=True) as connection:
        connection.execute(
            "INSERT INTO saved_comparisons(id, user_id, name, series, period, mode) VALUES (%s, %s, %s, %s, %s, %s)",
            (uuid4(), owner, fields["name"], fields["series"], fields["period"], fields["mode"]),
        )


def test_saved_serving_grants(store, owner):
    with store.connect() as connection:
        for table in ["followed_series", "saved_comparisons"]:
            for privilege in [
                "SELECT",
                "INSERT",
                "DELETE",
                "UPDATE",
                "TRUNCATE",
                "REFERENCES",
                "TRIGGER",
            ]:
                allowed = connection.execute(
                    "SELECT has_table_privilege(current_user, %s, %s)", (table, privilege)
                ).fetchone()[0]
                assert allowed == (privilege in {"SELECT", "INSERT", "DELETE"})
        connection.execute(
            "INSERT INTO followed_series(user_id, series) VALUES (%s, 'selic')", (owner,)
        )
        connection.execute(
            "INSERT INTO saved_comparisons(id, user_id, name, series, period, mode) "
            "VALUES (%s, %s, 'Rates', ARRAY['selic'], 'all', 'base_100')",
            (uuid4(), owner),
        )
        assert connection.execute("SELECT count(*) FROM followed_series").fetchone()[0] == 1
        assert connection.execute("SELECT count(*) FROM saved_comparisons").fetchone()[0] == 1
        connection.execute("DELETE FROM followed_series")
        connection.execute("DELETE FROM saved_comparisons")
        assert not connection.execute(
            "SELECT has_function_privilege(current_user, 'erase_saved_items()', 'EXECUTE')"
        ).fetchone()[0]
    for table in ["followed_series", "saved_comparisons"]:
        with pytest.raises(psycopg.errors.InsufficientPrivilege), store.connect() as connection:
            connection.execute(f"UPDATE {table} SET created_at = clock_timestamp()")


# The audit detail column arrives in a later migration, so history is compared by the columns that existed before it.
_COMPARED_COLUMNS = [
    ("users", "*"),
    ("api_keys", "*"),
    ("audit_log", "id, actor_id, action, target_id, occurred_at, request_id, result"),
]


def test_saved_upgrade_preserves_people_and_keys(empty_store, audit_before_detail):
    with empty_store.connect(migration=True) as connection:
        connection.execute(
            "CREATE TABLE cruzeiro_migrations (ordinal bigint GENERATED ALWAYS AS IDENTITY UNIQUE, "
            "name text PRIMARY KEY, sha256 text NOT NULL, applied_at timestamptz NOT NULL DEFAULT clock_timestamp())"
        )
        for name, checksum, source in db._migration_inventory()[:4]:
            connection.execute(source)
            connection.execute(
                "INSERT INTO cruzeiro_migrations(name, sha256) VALUES (%s, %s)", (name, checksum)
            )
        owner = uuid4()
        connection.execute(
            "INSERT INTO users(id, keycloak_subject, name, email, role, status) "
            "VALUES (%s, 'historical', 'Historical', 'person@example.test', 'member', 'active')",
            (owner,),
        )
        create(
            connection,
            owner,
            KeyRequest(name="Existing", scopes=("catalog:read",)),
            empty_store.settings,
            request_id=uuid4(),
        )
        before = [
            connection.execute(f"SELECT {columns} FROM {table}").fetchall()
            for table, columns in _COMPARED_COLUMNS
        ]
    assert db.migrate(empty_store.migration_url, serving_role=empty_store.serving_role) == [
        "005_saved_items.sql",
        "006_audit_detail.sql",
        "007_key_daily_usage.sql",
    ]
    with empty_store.connect(migration=True) as connection:
        after = [
            connection.execute(f"SELECT {columns} FROM {table}").fetchall()
            for table, columns in _COMPARED_COLUMNS
        ]
        assert after == before
        assert connection.execute("SELECT count(*) FROM followed_series").fetchone()[0] == 0
        assert connection.execute("SELECT count(*) FROM saved_comparisons").fetchone()[0] == 0
    assert db.migrate(empty_store.migration_url, serving_role=empty_store.serving_role) == []
