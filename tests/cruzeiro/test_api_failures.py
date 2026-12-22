# ruff: noqa: PLR2004
"""Fail closed at the HTTP boundary with real PostgreSQL failures and contention."""

import json
import os
import time
from contextlib import ExitStack
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from psycopg import sql
from test_api import _problem

from ofl.cruzeiro import auth
from ofl.cruzeiro.snapshot import Observation, _observation_index


def test_expired_key_matches_missing_key(service, store):
    client, _, issued = service
    with store.connect() as connection:
        connection.execute(
            "UPDATE api_keys SET expires_at = created_at + interval '1 microsecond' WHERE id = %s",
            (issued.key.id,),
        )
    expired = client.get("/api/v1/status")
    client.headers.pop("Authorization")
    missing = client.get("/api/v1/status")
    assert _problem(expired, 401, "unauthorized") == _problem(missing, 401, "unauthorized")
    assert expired.headers["www-authenticate"] == missing.headers["www-authenticate"] == "Bearer"


@pytest.mark.parametrize(
    "column,path",
    [
        ("requests_per_day", "/api/v1/series"),
        ("files_per_hour", "/api/v1/tables/mart_macro_dashboard/file"),
    ],
)
def test_each_window_enforces_its_limit(service, store, column, path):
    client, _, issued = service
    with store.connect() as connection:
        connection.execute(
            sql.SQL("UPDATE api_keys SET {} = 1 WHERE id = %s").format(sql.Identifier(column)),
            (issued.key.id,),
        )
    assert client.get(path).status_code == 200
    response = client.get(path)
    _problem(response, 429, "rate_limited")
    assert int(response.headers["retry-after"]) > 0
    with store.connect() as connection:
        counts = dict(
            connection.execute(
                "SELECT kind, sum(request_count) FROM rate_windows WHERE key_id = %s GROUP BY kind",
                (issued.key.id,),
            )
        )
    assert counts["minute"] == counts["day"] == 2
    if column == "files_per_hour":
        assert counts["files_hour"] == 2


def test_database_unavailable_fails_closed_without_secrets(service, store, caplog):
    client, app, issued = service
    assert client.get("/api/v1/status").status_code == 200
    database = psycopg.conninfo.conninfo_to_dict(store.serving_url)["dbname"]
    admin_url = os.environ["OFL_CRUZEIRO_TEST_DATABASE_URL"]
    with psycopg.connect(admin_url, autocommit=True) as admin:
        admin.execute(
            sql.SQL("ALTER DATABASE {} ALLOW_CONNECTIONS false").format(sql.Identifier(database))
        )
        admin.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s", (database,)
        )
        try:
            for path in ("/api/v1/status", "/readyz"):
                response = client.get(path)
                _problem(response, 503, "database_unavailable")
                assert issued.credential.get_secret_value() not in response.text
                assert store.serving_url not in response.text
            assert client.get("/healthz").status_code == 200
        finally:
            admin.execute(
                sql.SQL("ALTER DATABASE {} ALLOW_CONNECTIONS true").format(sql.Identifier(database))
            )
    assert store.serving_url not in caplog.text
    assert "password=" not in caplog.text
    assert issued.credential.get_secret_value() not in caplog.text
    assert app.state.pool.max_size == 4


def test_statement_and_pool_wait_have_bounded_failures(service, store):
    client, app, issued = service
    with store.connect() as blocker:
        blocker.execute(
            "UPDATE api_keys SET last_used_at = last_used_at WHERE id = %s", (issued.key.id,)
        )
        start = time.monotonic()
        response = client.get("/api/v1/status")
        elapsed = time.monotonic() - start
        _problem(response, 503, "database_unavailable")
        assert 2 <= elapsed < 5
    with ExitStack() as stack:
        for _ in range(app.state.pool.max_size):
            stack.enter_context(app.state.pool.connection())
        start = time.monotonic()
        response = client.get("/api/v1/status")
        elapsed = time.monotonic() - start
        _problem(response, 503, "database_unavailable")
        assert 1 <= elapsed < 4
    assert client.get("/api/v1/status").status_code == 200


def test_auth_and_counts_commit_together_before_snapshot_access(service, store, monkeypatch):
    client, app, issued = service
    acquire = app.state.reader.acquire

    def inspect_committed():
        with store.connect() as connection:
            assert connection.execute(
                "SELECT last_used_at IS NOT NULL FROM api_keys WHERE id = %s", (issued.key.id,)
            ).fetchone()[0]
            assert (
                connection.execute(
                    "SELECT sum(request_count) FROM rate_windows WHERE key_id = %s",
                    (issued.key.id,),
                ).fetchone()[0]
                == 2
            )
        stats = app.state.pool.get_stats()
        assert stats["pool_available"] == stats["pool_size"]
        return acquire()

    monkeypatch.setattr(app.state.reader, "acquire", inspect_committed)
    assert client.get("/api/v1/series").status_code == 200


def test_failed_count_rolls_back_verification_and_all_windows(service, store, monkeypatch):
    client, app, issued = service
    with store.connect(migration=True) as connection:
        connection.execute(
            "ALTER TABLE rate_windows ADD CONSTRAINT refuse_day CHECK (kind != 'day')"
        )

    def forbidden_read():
        pytest.fail("snapshot was accessed after failed quota transaction")

    monkeypatch.setattr(app.state.reader, "acquire", forbidden_read)
    _problem(client.get("/api/v1/series"), 503, "database_unavailable")
    with store.connect() as connection:
        assert (
            connection.execute(
                "SELECT last_used_at FROM api_keys WHERE id = %s", (issued.key.id,)
            ).fetchone()[0]
            is None
        )
        assert (
            connection.execute(
                "SELECT count(*) FROM rate_windows WHERE key_id = %s", (issued.key.id,)
            ).fetchone()[0]
            == 0
        )


def test_unexpected_error_is_sanitized_and_counted(service, store, monkeypatch, caplog):
    client, app, issued = service
    secret = issued.credential.get_secret_value()

    def fail():
        raise RuntimeError(secret + store.serving_url + "Authorization")

    monkeypatch.setattr(app.state.reader, "acquire", fail)
    response = client.get("/api/v1/series")
    _problem(response, 500, "internal_error")
    assert secret not in response.text + caplog.text
    assert store.serving_url not in response.text + caplog.text
    assert "Authorization" not in response.text + caplog.text
    with store.connect() as connection:
        assert (
            connection.execute(
                "SELECT sum(request_count) FROM rate_windows WHERE key_id = %s", (issued.key.id,)
            ).fetchone()[0]
            == 2
        )
    with store.connect(migration=True) as connection:
        assert connection.execute(
            "SELECT request_count, error_count FROM key_daily_usage WHERE key_id = %s",
            (issued.key.id,),
        ).fetchone() == (1, 1)


def test_key_usage_rolls_over_at_utc_midnight(service, store, monkeypatch):
    client, _, issued = service
    local_zone = timezone(timedelta(hours=-3))
    before_midnight = datetime(2026, 1, 4, 23, 59, tzinfo=UTC)
    after_midnight = (before_midnight + timedelta(minutes=1)).astimezone(local_zone)
    verification_times = iter([before_midnight, before_midnight, after_midnight, after_midnight])
    original_verify = auth.verify

    def verify_at_fixed_time(*args):
        verified = original_verify(*args)
        return verified.model_copy(update={"used_at": next(verification_times)})

    monkeypatch.setattr(auth, "verify", verify_at_fixed_time)
    with store.connect() as connection:
        connection.execute(
            "UPDATE api_keys SET requests_per_minute = 2 WHERE id = %s", (issued.key.id,)
        )
    assert client.get("/api/v1/status").status_code == 200
    assert client.get("/api/v1/tables/missing/file").status_code == 404
    assert client.post("/mcp", content="{}").status_code == 415
    with store.connect() as connection:
        connection.execute(
            "UPDATE api_keys SET requests_per_minute = 1 WHERE id = %s", (issued.key.id,)
        )
    assert client.get("/api/v1/status").status_code == 429
    client.headers.pop("Authorization")
    assert client.get("/api/v1/status").status_code == 401
    with store.connect(migration=True) as connection:
        rows = connection.execute(
            "SELECT key_id, utc_day, request_count, error_count, data_count, download_count, mcp_count, "
            "other_count, catalog_count "
            "FROM key_daily_usage ORDER BY utc_day"
        ).fetchall()
    assert rows == [
        (issued.key.id, date(2026, 1, 4), 2, 1, 1, 1, 0, 1, 1),
        (issued.key.id, date(2026, 1, 5), 2, 2, 1, 0, 1, 0, 2),
    ]


def _index(table, series):
    payload = pa.BufferOutputStream()
    pq.write_table(table, payload)
    return _observation_index(payload.getvalue().to_pybytes(), table.schema, series)


def test_exact_decimal_representation_and_etag_variation(service):
    client, app, _ = service
    version = app.state.reader.acquire()
    value = Decimal("123456789012345678.123456789012345678")
    day = date(2024, 1, 1)
    index = _index(
        pa.table({"series_id": ["selic"], "date": [day], "value": [value]}), version.series
    )["selic"]
    app.state.reader._version = replace(version, _observations={"selic": index})
    response = client.get("/api/v1/series/selic/observations")
    assert json.loads(response.text, parse_float=Decimal)["observations"][0]["value"] == value
    csv_response = client.get("/api/v1/series/selic/observations?format=csv")
    assert str(value) in csv_response.text
    assert response.headers["etag"] != csv_response.headers["etag"]
    app.state.reader._version = replace(app.state.reader.acquire(), run_id="changed")
    changed = client.get(
        "/api/v1/series/selic/observations", headers={"If-None-Match": response.headers["etag"]}
    )
    assert changed.status_code == 200
    assert changed.headers["etag"] != response.headers["etag"]


def test_default_and_maximum_page_sizes(service):
    client, app, _ = service
    version = app.state.reader.acquire()
    rows = tuple(
        Observation(date(1994, 7, 1) + timedelta(days=index), index) for index in range(10002)
    )
    app.state.reader._version = replace(
        version,
        _observations=_index(
            pa.table(
                {
                    "series_id": ["selic"] * len(rows),
                    "date": [row.date for row in rows],
                    "value": [row.value for row in rows],
                }
            ),
            version.series,
        ),
    )
    default = client.get("/api/v1/series/selic/observations").json()
    maximum = client.get("/api/v1/series/selic/observations?limit=10000").json()
    assert len(default["observations"]) == 1000
    assert len(maximum["observations"]) == 10000
    assert default["next_cursor"] and maximum["next_cursor"]


def test_host_header_cannot_hide_a_file_request_from_its_limit(service, store):
    client, _, issued = service
    with store.connect() as connection:
        connection.execute("UPDATE api_keys SET files_per_hour = 1 WHERE id = %s", (issued.key.id,))
    path = "/api/v1/tables/mart_macro_dashboard/file"
    crafted = {"Host": "localhost/api/v1/?"}
    assert client.get(path, headers=crafted).status_code == 200
    _problem(client.get(path, headers=crafted), 429, "rate_limited")


def test_malformed_keys_never_wait_for_the_database(service):
    client, app, _ = service
    with ExitStack() as stack:
        for _ in range(app.state.pool.max_size):
            stack.enter_context(app.state.pool.connection())
        start = time.monotonic()
        response = client.get("/api/v1/status", headers={"Authorization": "Bearer not-a-key"})
        elapsed = time.monotonic() - start
    _problem(response, 401, "unauthorized")
    assert elapsed < 1


def test_unexpected_error_is_logged_by_request_without_its_message(service, monkeypatch, capsys):
    client, app, _ = service

    def fail():
        raise RuntimeError("password=hidden")

    monkeypatch.setattr(app.state.reader, "acquire", fail)
    response = client.get("/api/v1/status")
    _problem(response, 500, "internal_error")
    printed = "".join(capsys.readouterr())
    assert response.headers["x-request-id"] in printed
    assert "RuntimeError" in printed
    assert "password=hidden" not in printed
