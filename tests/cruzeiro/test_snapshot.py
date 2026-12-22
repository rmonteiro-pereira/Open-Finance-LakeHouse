"""Exercise the reader through real publisher snapshots over local HTTP."""

# ruff: noqa: PLR2004

import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from decimal import Decimal
from functools import partial
from threading import Event
from time import monotonic

import duckdb
import pyarrow.parquet as pq
import pytest

from ofl.cruzeiro import snapshot_http
from ofl.cruzeiro.api import create_app
from ofl.cruzeiro.config import APISettings, SnapshotSettings
from ofl.cruzeiro.snapshot_contract import SnapshotError
from ofl.publish import LocalTarget, publish
from ofl.registry import load_registry


def _change_manifest(published, change):
    root, original = published
    manifest = json.loads(json.dumps(original))
    change(manifest)
    (root / "snapshots/good/manifest.json").write_text(json.dumps(manifest))


def _still_serves(reader, old, published):
    manifest_path = published[0] / "snapshots/good/manifest.json"
    manifest_path.write_bytes(manifest_path.read_bytes() + b" ")
    with pytest.raises(SnapshotError):
        reader.refresh()
    assert reader.acquire() is old
    assert old.observations("selic")[0].value == 0.12345678901234567
    assert reader.last_error


def test_values_and_open_files_match_parquet(published, server):
    root, manifest = published
    reader, requests, _ = server
    version = reader.refresh()
    original = pq.read_table(root / manifest["observations"]["path"]).to_pylist()
    for key in ("selic", "ipca"):
        expected = [(row["date"], row["value"]) for row in original if row["series_id"] == key]
        assert [(row.date, row.value) for row in version.observations(key)] == expected
    assert version.observations("selic")[1].value is None
    rows = version.observations("selic", date_from=date(2024, 1, 2), date_to=date(2024, 1, 3))
    assert [row.value for row in rows] == [None, 2.718281828459045]
    assert version.observations("selic", offset=2, limit=1) == rows[1:]
    assert version.observations("selic", date_from=date(2030, 1, 1)) == ()
    for descriptor in manifest["marts"]:
        if descriptor["download"]:
            assert (
                version.table_file(descriptor["name"]) == (root / descriptor["path"]).read_bytes()
            )
        else:
            site_slice = descriptor["name"] in {"mart_equity_daily", "mart_yield_curve"}
            assert ("/" + descriptor["path"] in requests) == site_slice
            with pytest.raises(LookupError):
                version.table_file(descriptor["name"])
    with pytest.raises(LookupError):
        version.observations("igp_m")
    assert version.status(now=version.generated_at)["age_seconds"] == 0
    with pytest.raises(TypeError):
        version.series["changed"] = version.series["selic"]


def test_corrupted_file_keeps_old_version(published, server):
    reader, _, _ = server
    old = reader.refresh()
    root, manifest = published
    path = root / manifest["observations"]["path"]
    payload = bytearray(path.read_bytes())
    offset = payload.index(b"DuckDB version")
    payload[offset] = ord("d")
    path.write_bytes(payload)
    assert pq.read_table(path).num_rows == manifest["observations"]["rows"]
    _still_serves(reader, old, published)


def test_wrong_count_keeps_old_version(published, server):
    reader, _, _ = server
    old = reader.refresh()
    _change_manifest(published, lambda manifest: manifest["observations"].update(rows=999))
    _still_serves(reader, old, published)


def test_wrong_columns_keeps_old_version(published, server):
    reader, _, _ = server
    old = reader.refresh()

    def change(manifest):
        manifest["observations"]["columns"][2]["type"] = "INTEGER"

    _change_manifest(published, change)
    _still_serves(reader, old, published)


@pytest.mark.parametrize(
    "path",
    [
        "snapshots/other/series/data.parquet",
        "snapshots/good/../outside.parquet",
        "https://elsewhere.test/data",
        "//elsewhere.test/data",
        "snapshots/good/%2e%2e/data",
        "snapshots/good/series/data?x=1",
        "snapshots/good/series/\\data",
    ],
)
def test_path_escape_keeps_old_version(published, server, path):
    reader, requests, _ = server
    old = reader.refresh()
    requests.clear()
    _change_manifest(published, lambda manifest: manifest["observations"].update(path=path))
    _still_serves(reader, old, published)
    assert requests == ["/latest.json", "/snapshots/good/manifest.json"]


def test_derived_download_refused_without_fetch(published, server):
    reader, requests, _ = server
    old = reader.refresh()

    def change(manifest):
        next(row for row in manifest["marts"] if row["redistribution"] == "derived")["download"] = (
            True
        )

    _change_manifest(published, change)
    requests.clear()
    _still_serves(reader, old, published)
    assert not any("mart_inflation_panel.parquet" in path for path in requests)


def test_non_open_catalog_observations_refused(published, server):
    reader, _, _ = server
    old = reader.refresh()
    root, manifest = published
    path = root / manifest["catalog"]
    catalog = json.loads(path.read_text())
    next(row for row in catalog["series"] if row["key"] == "selic")["redistribution"] = "derived"
    path.write_text(json.dumps(catalog))
    _still_serves(reader, old, published)


def _reply(handler, *, status=200, headers=None, payload=b""):
    handler.send_response(status)
    for name, value in (headers or {}).items():
        handler.send_header(name, str(value))
    handler.end_headers()
    try:
        handler.wfile.write(payload)
        handler.wfile.flush()
    except (BrokenPipeError, ConnectionResetError):
        pass


@pytest.mark.parametrize(
    "target",
    [
        "/latest.json",
        "/snapshots/good/manifest.json",
        "/snapshots/good/catalog.json",
        "/snapshots/good/series/observations.parquet",
    ],
)
def test_redirect_refused(published, server, target):
    reader, requests, overrides = server
    old = reader.refresh()
    requests.clear()
    overrides[target] = partial(_reply, status=302, headers={"Location": "/redirected"})
    _still_serves(reader, old, published)
    assert "/redirected" not in requests


@pytest.mark.parametrize(
    "target,maximum",
    [("/latest.json", 2 * 1024**2), ("/snapshots/good/series/observations.parquet", 32 * 1024**2)],
)
@pytest.mark.parametrize("declare", [False, True])
def test_oversized_body_refused(published, server, target, maximum, declare):
    reader, _, overrides = server
    old = reader.refresh()
    overrides[target] = partial(
        _reply,
        headers={"Content-Length": maximum + 1} if declare else {},
        payload=b"x" * (maximum + 1),
    )
    _still_serves(reader, old, published)
    assert "size limit exceeded" in reader.last_error


def test_declared_file_size_refused(published, server):
    reader, requests, _ = server
    old = reader.refresh()
    _change_manifest(
        published, lambda manifest: manifest["observations"].update(bytes=32 * 1024**2 + 1)
    )
    requests.clear()
    _still_serves(reader, old, published)
    assert "/snapshots/good/series/observations.parquet" not in requests


def test_endless_slow_body_refused(published, server, monkeypatch):
    reader, _, overrides = server
    old = reader.refresh()
    stopped = Event()

    def trickle(handler):
        handler.send_response(200)
        handler.end_headers()
        try:
            while not stopped.wait(0.01):
                handler.wfile.write(b" ")
                handler.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass

    monkeypatch.setattr(snapshot_http, "BODY_SECONDS", 0.15)
    overrides["/latest.json"] = trickle
    started = monotonic()
    try:
        _still_serves(reader, old, published)
        assert monotonic() - started < 2
    finally:
        stopped.set()


def test_old_request_remains_pinned_during_swap(published, server):
    reader, _, _ = server
    old = reader.refresh()
    root, _ = published
    entered = Event()
    swapped = Event()

    def request():
        pinned = reader.acquire()
        entered.set()
        assert swapped.wait(5)
        return (
            pinned.run_id,
            pinned.table_file("mart_macro_dashboard"),
            pinned.observations("selic"),
        )

    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(request)
        assert entered.wait(5)
        with duckdb.connect(config={"threads": 1}) as connection:
            connection.execute(
                "CREATE TABLE mart_macro_dashboard AS SELECT DATE '2025-01-01' AS month, 9 AS value"
            )
            connection.execute(
                "CREATE TABLE fact_observation AS SELECT 'selic' AS series_id, DATE '2025-01-01' AS date, 9.0 AS value"
            )
            publish(
                connection,
                LocalTarget(root),
                run_id="new",
                registry=load_registry("sources/registry.yml"),
                relation=lambda _layer, table: table,
            )
        current = reader.refresh()
        swapped.set()
        assert future.result() == (
            "good",
            old.table_file("mart_macro_dashboard"),
            old.observations("selic"),
        )
    assert current.run_id == "new"
    assert current.observations("selic")[0].value == 9
    assert old.run_id == "good"


@pytest.mark.parametrize(
    "url",
    [
        "http://example.com",
        "ftp://localhost",
        "https://example.com/a/../b",
        "https://user:pass@example.com",
        "https://example.com?x=1",
    ],
)
def test_snapshot_root_refused(url):
    with pytest.raises(ValueError):
        SnapshotSettings(snapshot_url=url)
    with pytest.raises(ValueError):
        SnapshotSettings(snapshot_url="https://example.com", snapshot_read_url=url)


def test_credits_keep_the_public_address_when_files_come_from_another(published, server):
    reader, requests, _ = server
    settings = APISettings(
        key_pepper="x" * 32, snapshot_url="https://example.com", snapshot_read_url=reader._http.root
    )
    version = create_app(settings).state.reader.refresh()
    assert "/latest.json" in requests
    assert version.catalog_url == f"https://example.com/snapshots/{version.run_id}/catalog.json"


def test_cluster_address_is_for_reads_only():
    inside = "http://edge.ofl.svc.cluster.local:8081"
    settings = SnapshotSettings(snapshot_url="https://example.com", snapshot_read_url=inside)
    assert settings.snapshot_read_url == inside + "/"
    with pytest.raises(ValueError):
        SnapshotSettings(snapshot_url=inside)
    with pytest.raises(ValueError):
        SnapshotSettings(
            snapshot_url="https://example.com",
            snapshot_read_url="http://svc.cluster.local.example.com",
        )


@pytest.mark.parametrize(
    "expression,column_type,expected",
    [
        ("'NaN'::DOUBLE", "DOUBLE", None),
        ("1.234567890123::DECIMAL(18,12)", "DECIMAL(18,12)", Decimal("1.234567890123")),
        ("9007199254740993::BIGINT", "BIGINT", 9007199254740993),
    ],
)
def test_missing_and_numeric_values_preserve_parquet(
    published, server, expression, column_type, expected
):
    reader, _, _ = server
    root, manifest = published
    descriptor = manifest["observations"]
    path = root / descriptor["path"]
    with duckdb.connect(config={"threads": 1}) as connection:
        connection.execute(
            f"COPY (SELECT 'selic' AS series_id, DATE '2024-01-01' AS date, {expression} AS value) "
            f"TO '{path}' (FORMAT PARQUET)"
        )
    payload = path.read_bytes()
    _change_manifest(
        published,
        lambda candidate: candidate["observations"].update(
            sha256=hashlib.sha256(payload).hexdigest(),
            bytes=len(payload),
            rows=1,
            columns=[
                {"name": "series_id", "type": "VARCHAR"},
                {"name": "date", "type": "DATE"},
                {"name": "value", "type": column_type},
            ],
        ),
    )
    assert reader.refresh().observations("selic")[0].value == expected


def test_lookup_does_not_scan_other_series(published, server):
    from dataclasses import replace  # noqa: PLC0415

    reader, _, _ = server
    version = reader.refresh()

    class RequestedSeriesOnly(dict):
        def get(self, key, default=None):
            assert key == "selic"
            return super().get(key, default)

        def __iter__(self):
            raise AssertionError("series query must not scan the index")

        def items(self):
            raise AssertionError("series query must not scan the index")

        def values(self):
            raise AssertionError("series query must not scan the index")

    indexed = replace(version, _observations=RequestedSeriesOnly(version._observations))
    rows = indexed.observations("selic", date_from=date(2024, 1, 2), date_to=date(2024, 1, 2))
    assert [(row.date, row.value) for row in rows] == [(date(2024, 1, 2), None)]


@pytest.mark.parametrize(
    "target,payload",
    [
        (
            "/latest.json",
            b'{"run_id":"","manifest":"snapshots/good/manifest.json","generated_at":"2024-01-01T00:00:00Z"}',
        ),
        ("/snapshots/good/manifest.json", b'{"schema_version":2}'),
        ("/snapshots/good/catalog.json", b'{"schema_version":1,"series":[{"key":null}]}'),
        ("/snapshots/good/catalog.json", b'{"schema_version":true,"series":[]}'),
        ("/snapshots/good/catalog.json", b'{"schema_version":1.0,"series":[]}'),
    ],
)
def test_invalid_success_body_keeps_old_version(published, server, target, payload):
    reader, _, overrides = server
    old = reader.refresh()
    overrides[target] = partial(_reply, payload=payload)
    _still_serves(reader, old, published)


@pytest.mark.parametrize("stage", ["headers", "chunk"])
def test_parser_trickle_cannot_extend_deadline(published, server, monkeypatch, stage):
    reader, _, overrides = server
    old = reader.refresh()
    stopped = Event()

    def trickle(handler):
        if stage == "headers":
            handler.wfile.write(b"HTTP/1.1 200 OK\r\nX-Slow: ")
        else:
            handler.wfile.write(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1;")
        handler.wfile.flush()
        try:
            while not stopped.wait(0.01):
                handler.wfile.write(b"x")
                handler.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass

    monkeypatch.setattr(snapshot_http, "BODY_SECONDS", 0.15)
    overrides["/latest.json"] = trickle
    started = monotonic()
    try:
        _still_serves(reader, old, published)
        assert monotonic() - started < 0.5
    finally:
        stopped.set()


def test_older_snapshots_without_download_credit_still_load(published, server):
    root, manifest = published
    for descriptor in [*manifest["marts"], manifest["observations"]]:
        descriptor.pop("attribution", None)
    (root / "snapshots/good/manifest.json").write_text(json.dumps(manifest))
    catalog_path = root / manifest["catalog"]
    catalog = json.loads(catalog_path.read_text())
    for item in catalog["series"]:
        item.pop("attribution", None)
    catalog_path.write_text(json.dumps(catalog))
    version = server[0].refresh()
    assert version.observations("selic")
    assert version.table_file("mart_macro_dashboard")
