# ruff: noqa: E402
"""Real PostgreSQL fixtures with a separate database and roles for every test."""

import os
import secrets
from dataclasses import dataclass, field
from uuid import uuid4

import pytest

psycopg = pytest.importorskip("psycopg", reason="install the cruzeiro extra for PostgreSQL tests")
from psycopg import sql
from psycopg.conninfo import make_conninfo

from ofl.cruzeiro.config import CruzeiroSettings
from ofl.cruzeiro.db import migrate


@dataclass
class Store:
    """Connect to an isolated database with either production role."""

    migration_url: str = field(repr=False)
    serving_url: str = field(repr=False)
    serving_role: str
    settings: CruzeiroSettings

    def connect(self, *, migration=False):
        """Open a transaction using the requested database role."""
        return psycopg.connect(self.migration_url if migration else self.serving_url)


@pytest.fixture
def empty_store():
    url = os.environ.get("OFL_CRUZEIRO_TEST_DATABASE_URL")
    if not url:
        pytest.skip(
            "OFL_CRUZEIRO_TEST_DATABASE_URL is unset; Cruzeiro tests require real PostgreSQL"
        )
    suffix = uuid4().hex
    database = "cz_test_" + suffix
    migration_role = "cz_migrate_" + suffix
    serving_role = "cz_serve_" + suffix
    with psycopg.connect(url, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE ROLE {} LOGIN").format(sql.Identifier(migration_role)))
        admin.execute(sql.SQL("CREATE ROLE {} LOGIN").format(sql.Identifier(serving_role)))
        try:
            admin.execute(
                sql.SQL("CREATE DATABASE {} OWNER {}").format(
                    sql.Identifier(database), sql.Identifier(migration_role)
                )
            )
            migration_password = secrets.token_urlsafe(32)
            serving_password = secrets.token_urlsafe(32)
            for role, password in (
                (migration_role, migration_password),
                (serving_role, serving_password),
            ):
                admin.execute(
                    sql.SQL("ALTER ROLE {} PASSWORD {}").format(
                        sql.Identifier(role), sql.Literal(password)
                    )
                )
            migration_url = make_conninfo(
                url, dbname=database, user=migration_role, password=migration_password
            )
            serving_url = make_conninfo(
                url, dbname=database, user=serving_role, password=serving_password
            )
            settings = CruzeiroSettings(
                key_pepper="test-pepper-" * 4, first_owner_subject="configured-owner"
            )
            yield Store(migration_url, serving_url, serving_role, settings)
        finally:
            admin.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(database))
            )
            admin.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(serving_role)))
            admin.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(migration_role)))


@pytest.fixture
def store(empty_store):
    migrate(empty_store.migration_url, serving_role=empty_store.serving_role)
    return empty_store


@pytest.fixture
def owner(store):
    identifier = uuid4()
    with store.connect(migration=True) as connection:
        connection.execute(
            "INSERT INTO users(id, keycloak_subject, email, name, role, status) "
            "VALUES (%s, %s, 'member@example.test', 'Member', 'member', 'active')",
            (identifier, str(identifier)),
        )
    return identifier
