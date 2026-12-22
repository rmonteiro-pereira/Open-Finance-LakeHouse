# ruff: noqa: PLR2004
"""Exercise public requests against verified files and isolated PostgreSQL stores."""

import base64
import csv
import hashlib
import io
import json
import shutil
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from ofl.cruzeiro.api import create_app
from ofl.cruzeiro.config import APISettings, CruzeiroSettings
from ofl.cruzeiro.keys import KeyRequest, create, generate, revoke


def _problem(response, status, code):
    assert response.status_code == status, response.text
    assert response.headers["content-type"] == "application/problem+json"
    body = response.json()
    assert body["code"] == code
    assert body["status"] == status
    assert UUID(body["request_id"])
    assert response.headers["x-request-id"] == body["request_id"]
    assert response.headers["x-content-type-options"] == "nosniff"
    return {key: value for key, value in body.items() if key != "request_id"}


def test_catalog_scope_and_restrictions(service):
    client, app, _ = service
    version = app.state.reader.acquire()
    metadata = version.series["selic"].model_copy(update={"rows": None})
    private = version.series["selic"].model_copy(
        update={"key": "hidden", "redistribution": "private"}
    )
    app.state.reader._version = replace(
        version, series={**version.series, "selic": metadata, "hidden": private}
    )
    listing = client.get("/api/v1/series").json()["series"]
    assert "hidden" not in {item["key"] for item in listing}
    for field in ("source", "domain", "frequency"):
        target = listing[0][field]
        filtered = client.get("/api/v1/series", params={field: target}).json()["series"]
        assert filtered == [item for item in listing if item[field] == target]
    detail = client.get("/api/v1/series/selic").json()
    assert detail["last_date"] == "2024-01-03"
    assert detail["available"]
    derived = next(item for item in listing if item["redistribution"] == "derived")
    assert derived["available"] is False
    assert derived["reason"] == "not_redistributable"
    _problem(
        client.get(f"/api/v1/series/{derived['key']}/observations"), 403, "not_redistributable"
    )
    for key in ("hidden", "missing"):
        _problem(client.get(f"/api/v1/series/{key}"), 404, "not_found")
        _problem(client.get(f"/api/v1/series/{key}/observations"), 404, "not_found")


def test_treasury_catalog_and_bond_observations(service):
    client, _, _ = service
    catalog = client.get("/api/v1/series", params={"source": "tesouro_direto"}).json()
    [treasury] = catalog["series"]
    detail = client.get("/api/v1/series/tesouro_direto").json()
    assert detail == {"snapshot_id": catalog["snapshot_id"], **treasury}
    assert treasury["available"] and treasury["reason"] is None
    assert treasury["observation_unit"] == "percent_per_year"
    assert treasury["bond_keys"] == ["LTN:2028-01-01", "LTN:2029-01-01"]
    path = treasury["observations_url"]
    assert path == "/api/v1/series/tesouro_direto/observations"
    _problem(client.get(path), 400, "bond_required")
    _problem(client.get(path, params={"bond": "LTN:2030-01-01"}), 404, "not_found")

    params = {"bond": "LTN:2029-01-01", "limit": 1}
    first_response = client.get(path, params=params)
    assert first_response.status_code == 200
    first = first_response.json()
    assert first["observations"] == [{"date": "2022-02-21", "value": 11.67}]
    assert first["attribution"] == treasury["attribution"]
    assert first["attribution"]["name"] == "Tesouro Transparente"
    assert first["attribution"]["license"] == "ODbL-1.0"
    cursor = first["next_cursor"]
    assert cursor == first_response.headers["x-next-cursor"]
    second = client.get(path, params={**params, "cursor": cursor}).json()
    assert second["observations"] == [{"date": "2022-02-22", "value": 11.53}]
    assert second["next_cursor"] is None
    _problem(
        client.get(path, params={**params, "bond": "LTN:2028-01-01", "cursor": cursor}),
        400,
        "invalid_cursor",
    )
    csv_page = client.get(path, params={**params, "format": "csv", "from": "2022-02-22"})
    assert csv_page.text == "date,value\r\n2022-02-22,11.53\r\n"
    assert 'rel="license"' in csv_page.headers["link"]
    _problem(client.get("/api/v1/tables/mart_yield_curve/file"), 403, "not_redistributable")


def test_queries_without_rows_return_an_empty_page(service):
    client, _, _ = service
    catalog = client.get("/api/v1/series").json()["series"]
    empty = next(item for item in catalog if item["reason"] == "no_observations")
    empty_series = client.get(f"/api/v1/series/{empty['key']}/observations")
    assert empty_series.status_code == 200
    assert empty_series.json()["observations"] == []
    empty_range = client.get("/api/v1/series/selic/observations", params={"from": "2030-01-01"})
    assert empty_range.status_code == 200
    assert empty_range.json()["observations"] == []
    assert empty_range.json()["next_cursor"] is None
    _problem(client.get("/api/v1/series/no_such_series/observations"), 404, "not_found")


def test_exact_values_dates_and_formats(service):
    client, app, _ = service
    expected = app.state.reader.acquire().observations("selic")
    response = client.get("/api/v1/series/selic/observations")
    actual = response.json()["observations"]
    assert [row["value"] for row in actual] == [row.value for row in expected]
    assert "NaN" not in response.text
    assert actual[1]["value"] is None
    bounded = client.get("/api/v1/series/selic/observations?from=2024-01-02&to=2024-01-02").json()
    assert bounded["observations"] == [{"date": "2024-01-02", "value": None}]
    response = client.get("/api/v1/series/selic/observations?format=csv")
    parsed = list(csv.DictReader(io.StringIO(response.text)))
    assert [None if row["value"] == "" else float(row["value"]) for row in parsed] == [
        row.value for row in expected
    ]
    assert response.headers["content-type"].startswith("text/csv")
    for query in (
        "limit=0",
        "limit=10001",
        "limit=no",
        "from=no",
        "from=2025-01-01&to=2024-01-01",
        "format=parquet",
    ):
        _problem(client.get("/api/v1/series/selic/observations?" + query), 400, "invalid_request")


def test_cursors_pin_query_and_snapshot(service, published):
    client, app, _ = service
    path = "/api/v1/series/selic/observations"
    first = client.get(path + "?limit=1").json()
    token = first["next_cursor"]
    assert token and "selic" not in token
    second = client.get(path, params={"limit": 1, "cursor": token}).json()
    assert second["observations"] == [{"date": "2024-01-02", "value": None}]
    third = client.get(path, params={"limit": 1, "cursor": second["next_cursor"]}).json()
    assert third["next_cursor"] is None
    for altered_path, parameters in (
        (path, {"limit": 2}),
        (path, {"limit": 1, "from": "2024-01-01"}),
        (path, {"limit": 1, "to": "2024-01-03"}),
        (path, {"limit": 1, "format": "csv"}),
        ("/api/v1/series/ipca/observations", {"limit": 1}),
    ):
        _problem(
            client.get(altered_path, params={**parameters, "cursor": token}), 400, "invalid_cursor"
        )
    raw = base64.urlsafe_b64decode(token + "=" * (-len(token) % 4))
    tampered = (
        base64.urlsafe_b64encode(raw.replace(b'"offset":1', b'"offset":2')).decode().rstrip("=")
    )
    for bad in ("", "nonsense", token[:-4] + "abcd", "%%%", tampered):
        _problem(client.get(path, params={"limit": 1, "cursor": bad}), 400, "invalid_cursor")
    root = published[0]
    shutil.copytree(root / "snapshots/good", root / "snapshots/new")
    manifest_path = root / "snapshots/new/manifest.json"
    manifest_path.write_text(
        manifest_path.read_text()
        .replace('"good"', '"new"')
        .replace("snapshots/good/", "snapshots/new/")
    )
    pointer = json.loads((root / "latest.json").read_text())
    pointer.update(run_id="new", manifest="snapshots/new/manifest.json")
    (root / "latest.json").write_text(json.dumps(pointer))
    app.state.reader.refresh()
    _problem(client.get(path, params={"limit": 1, "cursor": token}), 409, "snapshot_changed")


def test_authentication_uniform_and_immediate(service, store, owner, caplog):
    client, _, issued = service
    path = "/api/v1/status"
    secret = issued.credential.get_secret_value()
    headers = [
        {},
        {"Authorization": "Basic " + secret},
        {"Authorization": "Bearer"},
        {"Authorization": "Bearer  " + secret},
        {"Authorization": "Bearer " + generate("dev").get_secret_value()},
        {"Authorization": "Bearer " + secret.replace("cz_dev_", "cz_live_")},
    ]
    client.headers.pop("Authorization")
    bodies = [_problem(client.get(path, headers=value), 401, "unauthorized") for value in headers]
    bodies.append(
        _problem(client.get(path, params={"key": secret, "api_key": secret}), 401, "unauthorized")
    )
    response = client.get(path, headers={"Authorization": "Bearer " + secret})
    assert response.status_code == 200
    with store.connect(migration=True) as connection:
        connection.execute("UPDATE users SET status = 'suspended' WHERE id = %s", (owner,))
    bodies.append(
        _problem(
            client.get(path, headers={"Authorization": "Bearer " + secret}), 401, "unauthorized"
        )
    )
    with store.connect(migration=True) as connection:
        connection.execute("UPDATE users SET status = 'active' WHERE id = %s", (owner,))
    assert client.get(path, headers={"Authorization": "Bearer " + secret}).status_code == 200
    with store.connect() as connection:
        revoke(connection, owner, issued.key.id, request_id=uuid4())
    response = client.get(path, headers={"Authorization": "Bearer " + secret})
    bodies.append(_problem(response, 401, "unauthorized"))
    assert response.headers["www-authenticate"] == "Bearer"
    assert all(body == bodies[0] for body in bodies)
    assert secret not in caplog.text + response.text
    assert store.serving_url not in caplog.text + response.text


def test_scope_counting_conditional_and_files(service, store, owner):
    client, app, issued = service
    first = client.get("/api/v1/series")
    etag = first.headers["etag"]
    assert etag.startswith('"') and not etag.startswith("W/")
    response = client.get(
        "/api/v1/series", headers={"If-None-Match": etag, "X-Request-Id": "untrusted"}
    )
    assert response.status_code == 304 and response.content == b""
    assert response.headers["x-request-id"] != "untrusted"
    assert response.headers["cache-control"] == "private, no-cache"
    assert '"minute";q=60;w=60' in response.headers["ratelimit-policy"]
    with store.connect() as connection:
        restricted = create(
            connection,
            owner,
            KeyRequest(name="restricted", scopes=("series:read",)),
            store.settings,
            request_id=uuid4(),
        )
    response = client.get(
        "/api/v1/series",
        headers={
            "Authorization": "Bearer " + restricted.credential.get_secret_value(),
            "If-None-Match": etag,
        },
    )
    _problem(response, 403, "insufficient_scope")
    tables = client.get("/api/v1/tables").json()["tables"]
    available = next(item for item in tables if item["available"])
    response = client.get(f"/api/v1/tables/{available['name']}/file")
    assert response.content == app.state.reader.acquire().table_file(available["name"])
    assert hashlib.sha256(response.content).hexdigest() == response.headers["x-checksum-sha256"]
    assert "files_hour" in response.headers["ratelimit-policy"]
    derived = next(item for item in tables if item["redistribution"] == "derived")
    _problem(client.get(f"/api/v1/tables/{derived['name']}/file"), 403, "not_redistributable")
    _problem(client.get("/api/v1/tables/missing/file"), 404, "not_found")
    with store.connect() as connection:
        counts = dict(
            connection.execute(
                "SELECT kind, sum(request_count) FROM rate_windows WHERE key_id = %s GROUP BY kind",
                (issued.key.id,),
            )
        )
        denied = dict(
            connection.execute(
                "SELECT kind, sum(request_count) FROM rate_windows WHERE key_id = %s GROUP BY kind",
                (restricted.key.id,),
            )
        )
    assert counts == {"minute": 6, "day": 6, "files_hour": 3}
    assert denied == {"minute": 1, "day": 1}


def test_concurrent_instances_count_every_request(service, store):
    client, app, issued = service
    with store.connect() as connection:
        connection.execute(
            "UPDATE api_keys SET requests_per_minute = 7 WHERE id = %s", (issued.key.id,)
        )
    second_app = create_app(app.state.settings, reader=app.state.reader)
    with TestClient(second_app) as second:
        second.headers.update(client.headers)
        clients = [client, second]
        with ThreadPoolExecutor(max_workers=8) as workers:
            responses = list(
                workers.map(lambda index: clients[index % 2].get("/api/v1/status"), range(20))
            )
    assert sum(response.status_code == 200 for response in responses) == 7
    assert sum(response.status_code == 429 for response in responses) == 13
    for response in responses:
        if response.status_code == 429:
            _problem(response, 429, "rate_limited")
            assert 1 <= int(response.headers["retry-after"]) <= 60
    with store.connect() as connection:
        assert dict(
            connection.execute(
                "SELECT kind, sum(request_count) FROM rate_windows WHERE key_id = %s GROUP BY kind",
                (issued.key.id,),
            )
        ) == {"minute": 20, "day": 20}


def test_health_readiness_errors_schema_and_status(service, monkeypatch):
    client, app, _ = service
    assert client.get("/healthz").json() == {"status": "ok"}
    assert client.get("/readyz").status_code == 200
    status = client.get("/api/v1/status").json()
    assert status["snapshot_id"] == "good" and status["age_seconds"] > 0
    assert "run_id" not in status
    assert status["limits"] == {"minute": 60, "day": 10000, "files_hour": 30}
    assert status["expires_at"] and status["scopes"]
    app.state.reader.last_error = "sensitive exception detail"
    response = client.get("/api/v1/status")
    assert response.json()["last_refresh_result"] == "failed"
    assert "sensitive" not in response.text
    _problem(client.post("/api/v1/series"), 405, "method_not_allowed")
    _problem(client.get("/missing"), 404, "not_found")
    _problem(client.get("/api/docs"), 404, "not_found")
    client.headers.pop("Authorization")
    schema = client.get("/api/openapi.json").json()
    assert set(schema["paths"]) == {
        "/api/v1/series",
        "/api/v1/series/{key}",
        "/api/v1/series/{key}/observations",
        "/api/v1/tables",
        "/api/v1/tables/{name}/file",
        "/api/v1/status",
    }
    assert schema["components"]["securitySchemes"]["BearerKey"]["scheme"] == "bearer"
    for path in schema["paths"].values():
        operation = path["get"]
        assert operation["security"]
        representation = next(iter(operation["responses"]["200"]["content"].values()))
        assert "example" in representation or representation["schema"]["format"] == "binary"
        assert "503" in operation["responses"]
    _problem(client.get("/api/v1/series", headers={"If-None-Match": "*"}), 401, "unauthorized")
    app.state.reader._version = None
    _problem(client.get("/readyz"), 503, "snapshot_unavailable")
    assert client.get("/healthz").status_code == 200


def test_api_configuration_keeps_other_guards(monkeypatch):
    monkeypatch.setenv("OFL_CRUZEIRO_FIRST_OWNER_SUBJECT", "ignored-legacy-owner")
    settings = APISettings(key_pepper="x" * 32, snapshot_url="http://localhost/")
    assert not hasattr(settings, "first_owner_subject")
    assert CruzeiroSettings(key_pepper="x" * 32).key_pepper
    for invalid in (
        {"key_pepper": "short"},
        {"environment": "prod"},
        {"snapshot_url": "http://example.com/"},
    ):
        with pytest.raises(ValidationError):
            APISettings(**{"key_pepper": "x" * 32, "snapshot_url": "http://localhost/", **invalid})
