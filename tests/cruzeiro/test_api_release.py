"""Keep release identity, download accounting and cache validation at the HTTP boundary."""

# ruff: noqa: PLR2004

import hashlib
import json
from dataclasses import replace
from types import SimpleNamespace

import pyarrow as pa
import pytest
from test_api import _problem
from test_snapshot_limits import _replace_parquet

from ofl.cruzeiro import representations


@pytest.mark.parametrize("changed", ["observations", "catalog"])
def test_same_run_id_changed_content_invalidates_cursor(service, published, changed):
    client, app, _ = service
    path = "/api/v1/series/selic/observations"
    token = client.get(path, params={"limit": 1}).json()["next_cursor"]
    old = app.state.reader.acquire()
    root, manifest = published
    if changed == "observations":
        rows = old.observations("selic")
        _replace_parquet(
            published,
            pa.table(
                {
                    "series_id": ["selic"] * len(rows),
                    "date": [row.date for row in rows],
                    "value": [8.0] * len(rows),
                }
            ),
        )
    else:
        catalog_path = root / manifest["catalog"]
        catalog = json.loads(catalog_path.read_bytes())
        catalog["series"][0]["name"] = "Changed name"
        catalog_path.write_text(json.dumps(catalog))
        manifest_path = root / "snapshots/good/manifest.json"
        manifest_path.write_bytes(manifest_path.read_bytes() + b" ")
    current = app.state.reader.refresh()
    assert current.run_id == old.run_id
    assert (
        current.fingerprint
        == hashlib.sha256(
            (root / "snapshots/good/manifest.json").read_bytes()
            + (root / manifest["catalog"]).read_bytes()
        ).hexdigest()
    )
    assert current.fingerprint != old.fingerprint
    _problem(client.get(path, params={"limit": 1, "cursor": token}), 409, "snapshot_changed")


def test_only_exact_get_table_file_route_counts_files(service, store):
    client, app, issued = service
    version = app.state.reader.acquire()
    metadata = version.series["selic"].model_copy(update={"key": "file"})
    app.state.reader._version = replace(version, series={**version.series, "file": metadata})
    for path, expected_status in (
        ("/api/v1/series/file", 200),
        ("/api/v1/other/file", 404),
        ("/api/v1/tables/mart_macro_dashboard/extra/file", 404),
    ):
        assert client.get(path).status_code == expected_status
    assert client.post("/api/v1/tables/mart_macro_dashboard/file").status_code == 405
    with store.connect() as connection:
        counts = dict(
            connection.execute(
                "SELECT kind, sum(request_count) FROM rate_windows WHERE key_id = %s GROUP BY kind",
                (issued.key.id,),
            )
        )
        assert counts == {"minute": 4, "day": 4}
    assert client.get("/api/v1/tables/mart_macro_dashboard/file").status_code == 200
    with store.connect() as connection:
        assert (
            connection.execute(
                "SELECT sum(request_count) FROM rate_windows WHERE key_id = %s AND kind = 'files_hour'",
                (issued.key.id,),
            ).fetchone()[0]
            == 1
        )


def test_table_etag_precomputed_without_request_hash_or_copy(service, monkeypatch):
    client, app, _ = service
    version = app.state.reader.acquire()
    name = "mart_macro_dashboard"
    expected = representations.file_etag(version.fingerprint, version.tables[name].sha256)
    assert version.file_etags[name] == expected

    class FileBytes(bytes):
        def __radd__(self, other):
            raise AssertionError("file must never be copied into an ETag buffer")

    app.state.reader._version = replace(version, _files={name: FileBytes(version.table_file(name))})

    def refuse_hash(*args, **kwargs):
        raise AssertionError("request must reuse its table's ETag")

    monkeypatch.setattr(representations, "hashlib", SimpleNamespace(sha256=refuse_hash))
    path = f"/api/v1/tables/{name}/file"
    response = client.get(path)
    assert response.status_code == 200
    assert response.headers["etag"] == expected
    assert response.content == version.table_file(name)
    conditional = client.get(path, headers={"If-None-Match": expected})
    assert conditional.status_code == 304
    assert conditional.content == b""


def test_openapi_declares_pagination_binary_and_response_headers(service):
    client, _, _ = service
    paths = client.get("/api/openapi.json").json()["paths"]
    for operations in paths.values():
        responses = operations["get"]["responses"]
        assert {"ETag", "RateLimit", "RateLimit-Policy"} <= responses["200"]["headers"].keys()
        assert responses["429"]["headers"]["Retry-After"]["schema"]["type"] == "integer"
    observations = paths["/api/v1/series/{key}/observations"]["get"]["responses"]["200"]
    assert {"application/json", "text/csv"} <= observations["content"].keys()
    assert observations["headers"]["X-Next-Cursor"]["schema"]["type"] == "string"
    parquet = paths["/api/v1/tables/{name}/file"]["get"]["responses"]["200"]["content"]
    assert parquet["application/vnd.apache.parquet"]["schema"] == {
        "type": "string",
        "format": "binary",
    }
