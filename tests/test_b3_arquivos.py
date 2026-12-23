"""Unit tests for the B3 public-portal handler (arquivos.b3.com.br).

Parsers are tested against synthetic CSV bytes mirroring the real file headers
(``;``-separated, Latin-1, decimal comma, optional ``Status do Arquivo`` preamble).
Network I/O (the token handshake) is not exercised here.
"""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest
from deltalake import DeltaTable

from ofl.ingestion import b3_arquivos, landing
from ofl.ingestion.b3_arquivos import (
    _DEFAULT_SEGMENTS,
    _resolve_window,
    parse_instruments,
    parse_open_position,
    parse_trade_information,
)
from ofl.platform import metrics
from ofl.registry import load_registry

_OI = (
    "RptDt;TckrSymb;ISIN;Asst;XprtnCd;SgmtNm;OpnIntrst;VartnOpnIntrst;DstrbtnId;"
    "CvrdQty;TtlBlckdPos;UcvrdQty;TtlPos;BrrwrQty;LndrQty;CurQty;FwdPric\n"
    "2026-06-19;DI1F27;BRBMEFD1I4Z0;DI1;F27;FINANCIAL;6851297;82006;;;;;;;;;\n"
    "2026-06-19;CCMU26;BRBMEFCCMI11;CCM;U26;AGRIBUSINESS;1200;-30;;;;;;;;;\n"
).encode("latin-1")

_TRADE = (
    "Status do Arquivo: Final\n"
    "RptDt;TckrSymb;ISIN;SgmtNm;MinPric;MaxPric;TradAvrgPric;LastPric;OscnPctg;"
    "AdjstdQt;AdjstdQtTax;RefPric;TradQty;FinInstrmQty;NtlFinVol\n"
    "2026-06-19;DI1F27;BRBMEFD1I4Z0;FINANCIAL;14,225;14,265;14,249;14,255;0,06;"
    "93109,37;14,256;;9681;286656;26691234687,86\n"
).encode("latin-1")

# Only the columns the parser references need to be present.
_INST = (
    "Status do Arquivo: Final\n"
    "RptDt;TckrSymb;Asst;AsstDesc;SgmtNm;MktNm;SctyCtgyNm;XprtnDt;XprtnCd;ISIN;"
    "CFICd;OptnTp;CtrctMltplr;AllcnRndLot;TradgCcy;ExrcPric;OptnStyle;UndrlygTckrSymb1\n"
    "2026-06-19;DI1F27;DI1;DI1 JAN/27;FINANCIAL;FINANCIAL;;2027-01-04;F27;BRBMEFD1I4Z0;"
    "FUTSXX;;1;1;BRL;;;\n"
).encode("latin-1")


def test_parse_open_position():
    df = parse_open_position(_OI)
    assert df.height == 2
    di = df.filter(pl.col("symbol") == "DI1F27").row(0, named=True)
    assert di["open_interest"] == 6851297.0
    assert di["open_interest_var"] == 82006.0
    assert di["asset"] == "DI1" and di["segment"] == "FINANCIAL"
    assert di["date"] == date(2026, 6, 19)


def test_parse_trade_information_skips_preamble_and_decimal_comma():
    df = parse_trade_information(_TRADE)
    assert df.height == 1
    row = df.row(0, named=True)
    assert row["last_price"] == 14.255
    assert row["settlement_rate"] == 14.256  # AdjstdQtTax — the settlement rate
    assert row["contracts"] == 286656.0
    assert row["ref_price"] is None  # empty field -> null


def test_parse_instruments_dimension():
    df = parse_instruments(_INST)
    assert df.height == 1
    row = df.row(0, named=True)
    assert row["symbol"] == "DI1F27"
    assert row["expiration_date"] == date(2027, 1, 4)
    assert row["contract_multiplier"] == 1.0
    assert row["trading_ccy"] == "BRL"


def test_default_segments_are_futures_only():
    # Equity options are excluded by default (they ~25x the row count).
    assert _DEFAULT_SEGMENTS == ["FINANCIAL", "AGRIBUSINESS"]


def test_resolve_window_backfill_range_walks_weekdays():
    # 2026-06-19 is a Friday; the inclusive range to Mon 2026-06-22 skips the weekend.
    dates, is_backfill = _resolve_window({"start": "2026-06-19", "end": "2026-06-22"})
    assert is_backfill is True
    assert dates == [date(2026, 6, 19), date(2026, 6, 22)]


def test_resolve_window_default_lookback_is_not_backfill():
    dates, is_backfill = _resolve_window({"lookback_days": 3})
    assert is_backfill is False
    assert len(dates) == 3
    assert all(d.weekday() < 5 for d in dates)


def test_resolve_window_allow_env_false_ignores_backfill_override(monkeypatch):
    # The instrument snapshot must keep pulling a single latest day even when a
    # range backfill of the fact tables is configured via OFL_B3_WINDOW.
    monkeypatch.setenv("OFL_B3_WINDOW", "2026-06-01..2026-06-19")
    dates, is_backfill = _resolve_window({"lookback_days": 1}, allow_env=False)
    assert is_backfill is False
    assert len(dates) == 1


@pytest.fixture
def local_bronze(monkeypatch, tmp_path):
    """Keep real Delta writes local and disable optional metrics network I/O."""
    monkeypatch.delenv("OFL_B3_WINDOW", raising=False)
    monkeypatch.delenv("OFL_PUSHGATEWAY_URL", raising=False)
    monkeypatch.setattr(landing, "bronze_uri", lambda fact, key: str(tmp_path / key))
    monkeypatch.setattr(landing, "delta_storage_options", dict)
    return tmp_path


@pytest.mark.parametrize("series_key", ["b3_oi", "b3_deriv_quotes"])
@pytest.mark.parametrize("window_source", ["env", "registry"])
def test_window_replaces_only_returned_dates(monkeypatch, local_bronze, series_key, window_source):
    """Replace fetched days, preserve all other rows, and allow safe replay."""
    series = load_registry().series[series_key].model_copy(deep=True)
    template = _OI if series_key == "b3_oi" else _TRADE
    parser = b3_arquivos._PARSERS[series.extra["file"]]
    days = [date(2026, 6, day) for day in range(22, 27)]
    original = pl.concat(
        [parser(template.replace(b"2026-06-19", str(day).encode())) for day in days]
    )
    landing.land_bronze(series, original)
    uri = str(local_bronze / series_key)
    before = pl.from_arrow(DeltaTable(uri).to_pyarrow_table())
    if window_source == "env":
        monkeypatch.setenv("OFL_B3_WINDOW", "2026-06-24..2026-06-26")
    else:
        series.extra.update(start="2026-06-24", end="2026-06-26")

    def download(file_name, day):
        if day not in days[2:4]:
            return None
        return (
            template.replace(b"2026-06-19", str(day).encode())
            .replace(b"6851297", b"9999999")
            .replace(b"14,255", b"99,255")
        )

    monkeypatch.setattr(b3_arquivos, "_download", download)
    for _ in range(2):
        b3_arquivos.ingest_b3_arquivos(series)
        after = pl.from_arrow(DeltaTable(uri).to_pyarrow_table())
        untouched = ~pl.col("date").is_in(days[2:4])
        assert (
            after.filter(untouched)
            .sort("date", "symbol")
            .equals(before.filter(untouched).sort("date", "symbol"))
        )
        expected = pl.concat([parser(download(series.extra["file"], day)) for day in days[2:4]])
        assert (
            after.filter(~untouched)
            .select(original.columns)
            .sort("date", "symbol")
            .equals(expected.sort("date", "symbol"))
        )


@pytest.mark.parametrize("series_key", ["b3_oi", "b3_deriv_quotes"])
def test_daily_run_still_appends(monkeypatch, local_bronze, series_key):
    """Daily runs retain existing rows even when they fetch the same date."""
    series = load_registry().series[series_key].model_copy(deep=True)
    series.extra.pop("start", None)
    series.extra.pop("end", None)
    series.extra["lookback_days"] = 1
    template = _OI if series_key == "b3_oi" else _TRADE
    monkeypatch.setattr(b3_arquivos, "_download", lambda file_name, day: template)
    b3_arquivos.ingest_b3_arquivos(series)
    uri = str(local_bronze / series_key)
    before = pl.from_arrow(DeltaTable(uri).to_pyarrow_table())
    b3_arquivos.ingest_b3_arquivos(series)
    after = pl.from_arrow(DeltaTable(uri).to_pyarrow_table())
    assert after.height == before.height * 2
    assert after.filter(pl.col("load_id") == before["load_id"][0]).equals(before)


@pytest.mark.parametrize("series_key", ["b3_oi", "b3_deriv_quotes"])
def test_window_without_matching_segments_preserves_bronze(monkeypatch, local_bronze, series_key):
    """An empty filtered backfill must not erase existing dates."""
    series = load_registry().series[series_key].model_copy(deep=True)
    template = _OI if series_key == "b3_oi" else _TRADE
    parser = b3_arquivos._PARSERS[series.extra["file"]]
    landing.land_bronze(series, parser(template))
    uri = str(local_bronze / series_key)
    before = pl.from_arrow(DeltaTable(uri).to_pyarrow_table())
    series.extra["segments"] = ["EQUITY CALL"]
    monkeypatch.setenv("OFL_B3_WINDOW", "2026-06-19..2026-06-19")
    monkeypatch.setattr(b3_arquivos, "_download", lambda file_name, day: template)
    b3_arquivos.ingest_b3_arquivos(series)
    assert pl.from_arrow(DeltaTable(uri).to_pyarrow_table()).equals(before)


def test_instruments_keep_latest_day_whole_table_overwrite(monkeypatch, local_bronze):
    """Fact backfill overrides must not change instrument snapshot writes."""
    series = load_registry().series["b3_instruments"].model_copy(deep=True)
    series.extra["lookback_days"] = 1
    landing.land_bronze(series, parse_instruments(_INST.replace(b"DI1F27", b"OLD")))
    monkeypatch.setenv("OFL_B3_WINDOW", "2026-06-01..2026-06-19")
    requested_dates = []

    def download(file_name, day):
        requested_dates.append(day)
        return _INST.replace(b"2026-06-19", str(day).encode())

    monkeypatch.setattr(b3_arquivos, "_download", download)
    b3_arquivos.ingest_b3_arquivos(series)
    after = pl.from_arrow(DeltaTable(str(local_bronze / series.key)).to_pyarrow_table())
    assert len(requested_dates) == 1
    assert after["symbol"].to_list() == ["DI1F27"]
    assert after["date"].to_list() == requested_dates


def test_instruments_without_any_file_flag_failure_and_keep_snapshot(monkeypatch, local_bronze):
    """A discontinued snapshot file must raise the failure gauge, not pass silently."""
    series = load_registry().series["b3_instruments"]
    landing.land_bronze(series, parse_instruments(_INST))
    uri = str(local_bronze / series.key)
    before = pl.from_arrow(DeltaTable(uri).to_pyarrow_table())
    pushed = []
    monkeypatch.setattr(metrics, "_push", lambda series_key, body: pushed.append((series_key, body)))
    monkeypatch.setattr(b3_arquivos, "_download", lambda file_name, day: None)

    result = b3_arquivos.ingest_b3_arquivos(series)

    assert result["reason"] == "no_files"
    assert [series_key for series_key, _ in pushed] == ["b3_instruments"]
    assert "ofl_ingest_failed{" in pushed[0][1]
    assert 'reason="no_files"' in pushed[0][1]
    assert pl.from_arrow(DeltaTable(uri).to_pyarrow_table()).equals(before)
