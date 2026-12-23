# ruff: noqa: E402
"""Real PostgreSQL fixtures with a separate database and roles for every test."""

import hashlib
import os
import secrets
from dataclasses import dataclass, field
from datetime import date
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from importlib.resources import files
from threading import Thread
from uuid import uuid4

import duckdb
import pytest

psycopg = pytest.importorskip("psycopg", reason="install the cruzeiro extra for PostgreSQL tests")
pytest.importorskip("psycopg_pool", reason="install the cruzeiro extra for PostgreSQL tests")
from psycopg import sql
from psycopg.conninfo import make_conninfo

from ofl.cruzeiro.accounts import sign_in
from ofl.cruzeiro.config import CruzeiroSettings, SnapshotSettings
from ofl.cruzeiro.db import migrate
from ofl.cruzeiro.identity import Identity
from ofl.cruzeiro.snapshot import SnapshotReader
from ofl.publish import LocalTarget, publish
from ofl.registry import load_registry
from tests.cruzeiro.realm import realm, signing_key  # noqa: F401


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
            settings = CruzeiroSettings(key_pepper="test-pepper-" * 4)
            yield Store(migration_url, serving_url, serving_role, settings)
        finally:
            admin.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(database))
            )
            admin.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(serving_role)))
            admin.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(migration_role)))


@pytest.fixture
def audit_before_detail(monkeypatch):
    """Write key audit rows the way a database that predates migration 006 stores them."""

    def write_without_detail(connection, event):
        connection.execute(
            "INSERT INTO audit_log(id, actor_id, action, target_id, request_id, result) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            (
                uuid4(),
                event.actor_id,
                event.action,
                str(event.target_id),
                event.request_id,
                event.result,
            ),
        )

    monkeypatch.setattr("ofl.cruzeiro.keys.write_event", write_without_detail)


@pytest.fixture
def store(empty_store, request):
    if getattr(request, "param", None) == "upgraded":
        with empty_store.connect(migration=True) as connection:
            connection.execute(
                "CREATE TABLE cruzeiro_migrations (ordinal bigint GENERATED ALWAYS AS IDENTITY UNIQUE, "
                "name text PRIMARY KEY, sha256 text NOT NULL, applied_at timestamptz NOT NULL DEFAULT clock_timestamp())"
            )
            for name in ("001_accounts.sql", "002_keys.sql"):
                source = files("ofl.cruzeiro").joinpath("migrations", name).read_text()
                connection.execute(source)
                connection.execute(
                    "INSERT INTO cruzeiro_migrations(name, sha256) VALUES (%s, %s)",
                    (name, hashlib.sha256(source.encode()).hexdigest()),
                )
            for subject, role, status in (
                ("owner-one", "reader", "pending"),
                ("owner-two", "member", "active"),
                ("existing-owner", "owner", "active"),
            ):
                connection.execute(
                    "INSERT INTO users(id, keycloak_subject, email, name, role, status) VALUES (%s, %s, '', '', %s, %s)",
                    (uuid4(), subject, role, status),
                )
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


@pytest.fixture
def extra_tables():
    """SQL of more tables to publish. A test module that needs them has a fixture with this name."""
    return ()


@pytest.fixture
def published(tmp_path, extra_tables):
    registry = load_registry("sources/registry.yml")
    with duckdb.connect(config={"threads": 1}) as connection:
        connection.execute(
            "CREATE TABLE mart_macro_dashboard AS SELECT DATE '2024-01-01' AS month, 1.234567890123::DECIMAL(18,12) AS value"
        )
        connection.execute(
            "CREATE TABLE mart_inflation_panel AS SELECT DATE '2024-01-01' AS month, 2.0 AS value"
        )
        connection.execute(
            """
            CREATE TABLE mart_yield_curve AS
            SELECT *, date_diff('day', date, maturity) / 365.25 AS years_to_maturity,
                   yield AS buy_rate, 900.0::DOUBLE AS sell_price, 'prefixado' AS bond_type
            FROM (VALUES
                (DATE '2022-02-22', 'Tesouro Prefixado', DATE '2029-01-01', 11.53::DOUBLE, 'LTN:2029-01-01', 'tesouro_direto'),
                (DATE '2022-02-21', 'Tesouro Prefixado', DATE '2029-01-01', 11.67::DOUBLE, 'LTN:2029-01-01', 'tesouro_direto'),
                (DATE '2022-02-21', 'Tesouro Prefixado', DATE '2028-01-01', 11.20::DOUBLE, 'LTN:2028-01-01', 'tesouro_direto'),
                (DATE '2022-02-21', 'Tesouro Prefixado', DATE '2029-01-01', 99.0::DOUBLE, 'LTN:2029-01-01', 'anbima'),
                (DATE '2022-02-21', 'Tesouro Prefixado', DATE '2030-01-01', 98.0::DOUBLE, 'LTN:2030-01-01', 'bacen_demab')
            ) t(date, bond, maturity, yield, bond_key, source)
            """
        )
        # One B3 COTAHIST row per stock and a Yahoo row: only the first kind reaches the site slice.
        connection.execute(
            "CREATE TABLE mart_equity_daily AS SELECT * FROM (VALUES "
            "('PETR4', DATE '2024-01-02', 'b3_cotahist', 37.9, 38.4, 37.5, 38.1, 1000.0, 0.5), "
            "('B3SA3', DATE '2024-01-02', 'b3_cotahist', 12.9, 13.4, 12.5, 13.1, 2000.0, 0.4), "
            "('^GSPC', DATE '2024-01-02', 'yahoo_global', 4900.0, 4950.0, 4890.0, 4940.0, 0.0, 0.8)) "
            "t(symbol, date, source, open, high, low, close, volume, daily_return_pct)"
        )
        connection.execute(
            "CREATE TABLE fact_observation(series_id VARCHAR, date DATE, value DOUBLE)"
        )
        connection.executemany(
            "INSERT INTO fact_observation VALUES (?, ?, ?)",
            [
                ("selic", date(2024, 1, 1), 0.12345678901234567),
                ("selic", date(2024, 1, 2), None),
                ("selic", date(2024, 1, 3), 2.718281828459045),
                ("ipca", date(2024, 1, 1), 1.25),
                ("igp_m", date(2024, 1, 1), 99.0),
            ],
        )
        for statement in extra_tables:
            connection.execute(statement)
        manifest = publish(
            connection,
            LocalTarget(tmp_path),
            run_id="good",
            registry=registry,
            relation=lambda _layer, table: table,
        )
    return tmp_path, manifest


@pytest.fixture
def server(published):
    root, _ = published
    requests = []
    overrides = {}

    class Handler(SimpleHTTPRequestHandler):
        def do_GET(self):
            requests.append(self.path)
            if self.path in overrides:
                overrides[self.path](self)
                return
            super().do_GET()

        def log_message(self, *_args):
            pass

    http = ThreadingHTTPServer(("127.0.0.1", 0), partial(Handler, directory=str(root)))
    thread = Thread(target=http.serve_forever, daemon=True)
    thread.start()
    reader = SnapshotReader(SnapshotSettings(snapshot_url=f"http://127.0.0.1:{http.server_port}"))
    try:
        yield reader, requests, overrides
    finally:
        reader.cancel_refresh()
        http.shutdown()
        http.server_close()
        thread.join()


@pytest.fixture
def service(store, owner, server):
    """Serve a verified snapshot with a fully scoped key on the real database."""
    from fastapi.testclient import TestClient  # noqa: PLC0415

    from ofl.cruzeiro.api import create_app  # noqa: PLC0415
    from ofl.cruzeiro.config import APISettings  # noqa: PLC0415
    from ofl.cruzeiro.keys import KeyRequest, create  # noqa: PLC0415

    reader = server[0]
    reader.refresh()
    settings = APISettings(
        database_url=store.serving_url,
        key_pepper=store.settings.key_pepper,
        snapshot_url="http://localhost/",
    )
    with store.connect() as connection:
        issued = create(
            connection,
            owner,
            KeyRequest(name="http", scopes=("catalog:read", "series:read", "files:read")),
            store.settings,
            request_id=uuid4(),
        )
    app = create_app(settings, reader=reader)
    with TestClient(app, raise_server_exceptions=False) as client:
        client.headers["Authorization"] = "Bearer " + issued.credential.get_secret_value()
        yield client, app, issued


@pytest.fixture
def administrator(store):
    with store.connect() as connection:
        return sign_in(
            connection,
            Identity(owner=True, subject="configured-owner"),
            store.settings,
            request_id=uuid4(),
        ).id


@pytest.fixture
def applicant(store):
    identity = Identity(
        subject="applicant", email="person@example.test", email_verified=True, name="Person"
    )
    with store.connect() as connection:
        account = sign_in(connection, identity, store.settings, request_id=uuid4())
    return account, identity


@pytest.fixture
def admitted_applicant(store, administrator, applicant):
    """Admit a member through an owner decision before testing account changes."""
    from ofl.cruzeiro.admission import (  # noqa: PLC0415
        AccessRequest,
        decide_request,
        request_access,
    )

    account, identity = applicant
    with store.connect() as connection:
        identifier = request_access(
            connection, account.id, identity, AccessRequest(reason="Data"), request_id=uuid4()
        )
        decide_request(connection, administrator, identifier, approve=True, request_id=uuid4())
    return account, identity


@pytest.fixture
def account_service(store, realm, signing_key):  # noqa: F811
    """Serve account routes against a disposable store and a local signed-token realm."""
    from fastapi.testclient import TestClient  # noqa: PLC0415

    from ofl.cruzeiro.api import create_app  # noqa: PLC0415
    from ofl.cruzeiro.config import APISettings  # noqa: PLC0415
    from tests.cruzeiro.realm import token  # noqa: PLC0415

    settings = APISettings(
        database_url=store.serving_url,
        key_pepper=store.settings.key_pepper,
        snapshot_url="http://localhost/",
        issuer=realm[0].issuer,
        jwks_url=realm[0].jwks_url,
        public_origin="https://cruzeiro.example.test",
    )
    reader = SnapshotReader(SnapshotSettings(snapshot_url=settings.snapshot_url))
    app = create_app(settings, reader=reader)
    with TestClient(app, raise_server_exceptions=False) as client:
        client.headers["Origin"] = settings.public_origin

        def headers(subject="configured-owner", **claims):
            if subject == "configured-owner":
                claims.setdefault("realm_access", {"roles": ["cruzeiro-owner"]})
            return {
                "Authorization": "Bearer "
                + token(
                    signing_key, realm[0], sub=subject, email=subject + "@example.test", **claims
                )
            }

        yield client, app, headers
