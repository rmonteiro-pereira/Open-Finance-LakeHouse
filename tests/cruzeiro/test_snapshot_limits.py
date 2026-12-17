"""Reject unsafe candidates before downloads or decoding and reuse immutable releases."""

# ruff: noqa: PLR2004

import hashlib
import json
from datetime import date

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from test_snapshot import _change_manifest, _still_serves

from ofl.cruzeiro import snapshot

# The site slice published with the synthetic snapshot; only its `symbol` column is decoded.
EQUITY_SLICE_COLUMNS = ["symbol", "date", "open", "high", "low", "close", "volume"]


def test_unchanged_refresh_only_reads_pointer_and_manifest(server):
    reader, requests, _ = server
    version = reader.refresh()
    requests.clear()
    reader.last_error = "previous failure"
    assert reader.refresh() is version
    assert requests == ["/latest.json", "/snapshots/good/manifest.json"]
    assert reader.last_error is None


@pytest.mark.parametrize("inputs", [[], ["missing"], ["selic", "igp_m"]])
def test_table_inputs_require_open_catalog_series(published, server, inputs):
    reader, requests, _ = server
    old = reader.refresh()

    def change(manifest):
        next(item for item in manifest["marts"] if item["download"])["inputs"] = inputs

    _change_manifest(published, change)
    requests.clear()
    _still_serves(reader, old, published)
    assert "table inputs are not open" in reader.last_error
    assert not any(path.endswith(".parquet") for path in requests)


def test_cumulative_file_budget_precedes_all_file_downloads(published, server):
    reader, requests, _ = server
    old = reader.refresh()

    def change(manifest):
        manifest["observations"]["bytes"] = 20 * 1024**2
        next(item for item in manifest["marts"] if item["download"])["bytes"] = 20 * 1024**2

    _change_manifest(published, change)
    requests.clear()
    _still_serves(reader, old, published)
    assert "cumulative file size" in reader.last_error
    assert not any(path.endswith(".parquet") for path in requests)


def _replace_parquet(published, table, *, observation=True, use_dictionary=False):
    root, manifest = published
    descriptor = (
        manifest["observations"]
        if observation
        else next(item for item in manifest["marts"] if item["download"])
    )
    path = root / descriptor["path"]
    pq.write_table(table, path, compression="zstd", use_dictionary=use_dictionary)
    payload = path.read_bytes()
    descriptor.update(
        bytes=len(payload), sha256=hashlib.sha256(payload).hexdigest(), rows=table.num_rows
    )
    (root / "snapshots/good/manifest.json").write_text(json.dumps(manifest))
    return descriptor


@pytest.mark.parametrize(
    "failure", ["rows", "columns", "types", "observation_limit", "uncompressed"]
)
def test_footer_rejected_before_decoding(published, server, monkeypatch, failure):
    reader, _, _ = server
    old = reader.refresh()
    if failure == "uncompressed":
        table = pa.table({"padding": ["x" * 1024] * 65537})
        descriptor = _replace_parquet(published, table, observation=False)
        descriptor["columns"] = [{"name": "padding", "type": "VARCHAR"}]
        expected_error = "uncompressed size limit"
    elif failure == "observation_limit":
        count = 500001
        table = pa.table(
            {
                "series_id": ["selic"] * count,
                "date": [date(2024, 1, 1)] * count,
                "value": [1.0] * count,
            }
        )
        _replace_parquet(published, table)
        expected_error = "observation row limit"
    else:
        descriptor = published[1]["observations"]
        if failure == "rows":
            descriptor["rows"] += 1
            expected_error = "row count mismatch"
        else:
            descriptor["columns"][0]["name" if failure == "columns" else "type"] = "wrong"
            expected_error = "column mismatch"
    (published[0] / "snapshots/good/manifest.json").write_text(json.dumps(published[1]))
    decoded = []

    def record_decode(*args, **kwargs):
        decoded.append(True)
        raise AssertionError("candidate must fail before decoding")

    monkeypatch.setattr(pq.ParquetFile, "read", record_decode)
    _still_serves(reader, old, published)
    assert expected_error in reader.last_error
    assert not decoded


def test_tables_use_footer_only_and_observations_use_compact_vectors(server, monkeypatch):
    reader, _, _ = server
    original_batches = pq.ParquetFile.iter_batches
    decoded_columns = []

    def refuse_whole_file(*args, **kwargs):
        pytest.fail("a whole file was decoded at once")

    def record_decode(parquet, *args, **kwargs):
        decoded_columns.append(parquet.schema_arrow.names)
        return original_batches(parquet, *args, **kwargs)

    monkeypatch.setattr(pq.ParquetFile, "read", refuse_whole_file)
    monkeypatch.setattr(pq.ParquetFile, "iter_batches", record_decode)
    version = reader.refresh()
    assert decoded_columns == [["series_id", "date", "value"], EQUITY_SLICE_COLUMNS]
    assert version.stock_codes == {"PETR4", "B3SA3"}
    for index in version._observations.values():
        assert isinstance(index.dates, memoryview) and index.dates.readonly
        assert isinstance(index.values, pa.Array)
        assert index.dates.nbytes == len(index.values) * 4
    original_observation = snapshot.Observation
    constructed = []

    def record_observation(day, value):
        constructed.append(day)
        return original_observation(day, value)

    monkeypatch.setattr(snapshot, "Observation", record_observation)
    page = version.observations("selic", offset=1, limit=1)
    assert len(page) == len(constructed) == 1
    assert page[0].value is None


def test_repeated_long_identity_is_refused_without_expanding_it(published, server):
    reader, _, _ = server
    old = reader.refresh()
    rows = 200_000
    long_identity = pa.DictionaryArray.from_arrays(pa.array([0] * rows, pa.int32()), ["x" * 1024])
    table = pa.table(
        {
            "series_id": long_identity.cast(pa.string()),
            "date": pa.array(range(rows), pa.int32()).cast(pa.date32()),
            "value": pa.array([1.0] * rows),
        }
    )
    _replace_parquet(published, table, use_dictionary=["series_id"])
    del table, long_identity
    previous_pool = pa.default_memory_pool()
    measured_pool = pa.proxy_memory_pool(previous_pool)
    pa.set_memory_pool(measured_pool)
    try:
        _still_serves(reader, old, published)
    finally:
        pa.set_memory_pool(previous_pool)
    assert "non-open or invalid observation identity" in reader.last_error
    assert measured_pool.max_memory() < 32 * 1024**2


@pytest.mark.parametrize("day", [date.max.toordinal() + 1, date.min.toordinal() - 1])
def test_dates_outside_the_calendar_are_refused(published, server, day):
    reader, _, _ = server
    old = reader.refresh()
    table = pa.table(
        {
            "series_id": ["selic"],
            "date": pa.array([day - date(1970, 1, 1).toordinal()], pa.int32()).cast(pa.date32()),
            "value": [1.0],
        }
    )
    _replace_parquet(published, table)
    _still_serves(reader, old, published)
    assert "outside the supported calendar" in reader.last_error
