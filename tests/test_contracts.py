from datetime import date

import deltalake
import polars as pl
import pytest

from ofl.ingestion.landing import land_bronze
from ofl.platform import metrics
from ofl.quality.contracts import ContractBreach, validate_observation
from ofl.registry import load_registry

SCHEMA = {"series_id": pl.String, "date": pl.Date, "value": pl.Float64}


def _frame(rows):
    return pl.DataFrame(rows, schema=SCHEMA)


def test_good_frame_passes():
    df = _frame({"series_id": ["selic", "selic"], "date": [date(2024, 1, 1), date(2024, 1, 2)], "value": [11.0, 11.25]})
    assert validate_observation(df, max_value=100.0).height == 2


def test_out_of_range_rejected():
    df = _frame({"series_id": ["selic", "selic"], "date": [date(2024, 1, 1), date(2024, 1, 2)], "value": [11.0, 250.0]})
    with pytest.raises(ValueError):
        validate_observation(df, max_value=100.0)


def test_null_date_rejected():
    df = _frame({"series_id": ["x"], "date": [None], "value": [1.0]})
    with pytest.raises(Exception):
        validate_observation(df)


def test_duplicate_key_rejected():
    df = _frame({"series_id": ["s", "s"], "date": [date(2024, 1, 1), date(2024, 1, 1)], "value": [1.0, 2.0]})
    with pytest.raises(Exception):
        validate_observation(df)


def test_a_breach_is_recorded_once_and_raised_as_one_type_before_anything_is_stored(monkeypatch):
    recorded = []
    written = []
    monkeypatch.setattr(metrics, "record_dq_failure", lambda series, check: recorded.append((series.key, check)))
    monkeypatch.setattr(deltalake, "write_deltalake", lambda *_args, **_options: written.append(True))
    series = load_registry("sources/registry.yml").series["selic"]
    above_the_maximum = pl.DataFrame({"date": [date(2024, 1, 1)], "value": [series.max_value + 1]})

    with pytest.raises(ContractBreach, match="selic: 1 value"):
        land_bronze(series, above_the_maximum)
    assert recorded == [("selic", "ValueError")]
    assert written == []
