"""BCB Demab secondary-market trades: encoding, decimals, blank rates, derived value and month selection."""

from datetime import date
from pathlib import Path

import polars as pl
import pytest
import requests
from structlog.testing import capture_logs

from ofl.attribution import attribution
from ofl.bond_identity import bond_key, family_of_tesouro_product
from ofl.ingestion import bacen_demab
from ofl.ingestion.bacen_demab import (
    SOURCE_COLUMNS,
    TRADE_COLUMNS,
    DemabFormatError,
    months_to_fetch,
    parse_negotiations,
)
from ofl.registry import load_registry

SAMPLE = Path(__file__).parent / "fixtures" / "fixed_income" / "demab_negt_sample.csv"
SAMPLE_ROWS = 4
HTTP_ERROR_FLOOR = 400
LFT_QUANTITY = 988474
MONTHS_FROM_2003_01_TO_2004_02 = 14


def _trades() -> pl.DataFrame:
    return parse_negotiations(SAMPLE.read_bytes())


def _row(isin: str) -> dict:
    return _trades().filter(pl.col("isin") == isin).row(0, named=True)


def test_every_column_becomes_a_typed_row():
    trades = _trades()
    assert trades.columns == TRADE_COLUMNS
    assert trades.height == SAMPLE_ROWS
    assert trades.schema["date"] == pl.Date
    assert trades.schema["quantity"] == pl.Int64
    assert trades.schema["price_avg"] == pl.Float64


def test_comma_decimals_and_dates_are_read_the_brazilian_way():
    lft = _row("BRSTNCLF1RG5")
    assert lft["date"] == date(2026, 11, 3)
    assert lft["maturity"] == date(2027, 3, 1)
    assert lft["issue_date"] == date(2020, 7, 3)
    assert lft["price_avg"] == pytest.approx(20212.06092)
    assert lft["rate_min"] == pytest.approx(-0.4842)
    assert lft["quantity"] == LFT_QUANTITY


def test_blank_rates_and_par_value_stay_null():
    ntn_f = _row("BRSTNCNTF1Z7")
    assert ntn_f["rate_min"] is None
    assert ntn_f["rate_avg"] is None
    assert ntn_f["rate_max"] is None
    assert ntn_f["price_avg"] == pytest.approx(741.161972)


def test_an_empty_traded_value_is_derived_from_quantity_and_average_price():
    lft = _row("BRSTNCLF1RG5")
    assert lft["value_is_derived"] is True
    assert lft["value"] == pytest.approx(LFT_QUANTITY * 20212.06092)


def test_a_reported_traded_value_is_kept_and_not_marked_derived():
    text = SAMPLE.read_text(encoding="utf-8").splitlines()
    fields = text[1].split(";")
    fields[SOURCE_COLUMNS.index("VALOR NEGOCIADO")] = "1.000,50"
    reported = parse_negotiations("\n".join([text[0], ";".join(fields)]).encode("latin-1"))
    row = reported.row(0, named=True)
    assert row["value"] == pytest.approx(1000.50)
    assert row["value_is_derived"] is False


def test_latin1_text_is_decoded_not_damaged():
    text = SAMPLE.read_text(encoding="utf-8").splitlines()
    fields = text[1].split(";")
    fields[SOURCE_COLUMNS.index("SIGLA")] = "LFT-Ação"
    row = parse_negotiations("\n".join([text[0], ";".join(fields)]).encode("latin-1")).row(
        0, named=True
    )
    assert row["bond_family"] == "LFT-Ação"


def test_bond_key_is_the_acronym_and_the_maturity():
    assert _row("BRSTNCLTN8I0")["bond_key"] == "LTN:2027-04-01"
    assert _row("BRSTNCNTB682")["bond_key"] == "NTN-B:2027-05-15"


def test_another_layout_is_refused():
    with pytest.raises(DemabFormatError, match="unexpected Demab columns"):
        parse_negotiations(b"DATA MOV;SIGLA\n03/11/2026;LFT\n")


def test_a_daily_run_reads_this_month_and_the_one_before():
    assert months_to_fetch({"months_back": 1}, date(2026, 12, 17)) == ["202611", "202612"]
    assert months_to_fetch({"months_back": 1}, date(2026, 1, 5)) == ["202512", "202601"]


def test_a_rebuild_reads_every_month_from_the_first_file():
    months = months_to_fetch({"from_month": "2003-01"}, date(2004, 2, 10))
    assert months[0] == "200301"
    assert months[-1] == "200402"
    assert len(months) == MONTHS_FROM_2003_01_TO_2004_02


def test_a_month_before_the_first_file_is_refused():
    with pytest.raises(ValueError, match="first Demab file"):
        months_to_fetch({"from_month": "2002-12"}, date(2026, 12, 17))


def test_the_licence_is_not_claimed_while_it_is_pending():
    credit = attribution("bacen_demab", "bacen_demab_trades")
    assert credit.license is None
    assert "pending" in credit.condition


def test_files_before_the_brokerage_columns_were_added_parse_with_nulls():
    old_header = ";".join(SOURCE_COLUMNS[:-2])
    old_row = "02/01/2003;LFT;211617;BRSTNCLFTER4;05/08/1998;08/01/2003;2;2;4631,96;2315,98130424;2315,98130424;2315,98130424;2316,70050919;2316,72256650;2,04;2,04;2,04"
    row = parse_negotiations(f"{old_header}\n{old_row}\n".encode("latin-1")).row(0, named=True)
    assert row["brokered_trades"] is None
    assert row["brokered_quantity"] is None
    assert row["value"] == pytest.approx(4631.96)
    assert row["value_is_derived"] is False


@pytest.mark.parametrize(
    ("acronym", "selic_code", "expected_family"),
    [
        ("NTN-B", "760199", "NTN-B"),
        ("NTN-B", "760198", "NTN-B Principal"),
        ("NTN-B", "760197", "NTN-B Cupom"),
        ("NTN-F", "950199", "NTN-F"),
        ("NTN-F", "950198", "NTN-F Principal"),
        ("NTN-F", "950197", "NTN-F Cupom"),
        ("LTN", "100000", "LTN"),
        ("NTNC", "770999", "NTNC"),
    ],
)
def test_the_selic_code_tells_the_products_of_one_acronym_apart(
    acronym, selic_code, expected_family
):
    text = SAMPLE.read_text(encoding="utf-8").splitlines()
    fields = text[1].split(";")
    fields[SOURCE_COLUMNS.index("SIGLA")] = acronym
    fields[SOURCE_COLUMNS.index("CODIGO")] = selic_code
    fields[SOURCE_COLUMNS.index("VENCIMENTO")] = "15/05/2035"
    row = parse_negotiations("\n".join([text[0], ";".join(fields)]).encode("latin-1")).row(
        0, named=True
    )
    assert row["acronym"] == acronym
    assert row["bond_family"] == expected_family
    assert row["bond_key"] == f"{expected_family}:2035-05-15"


def test_the_principal_strip_joins_the_retail_ipca_plus_product():
    retail = pl.DataFrame({"product": ["Tesouro IPCA+"], "maturity": [date(2035, 5, 15)]})
    retail_key = retail.select(
        bond_key(family_of_tesouro_product(pl.col("product")), pl.col("maturity"))
    ).item()
    assert retail_key == "NTN-B Principal:2035-05-15"


class _StubResponse:
    def __init__(self, status_code: int):
        self.status_code = status_code

    def raise_for_status(self):
        if self.status_code >= HTTP_ERROR_FLOOR:
            raise requests.HTTPError(f"{self.status_code} error")


def _answer_with(monkeypatch, status_code: int):
    monkeypatch.setattr(
        bacen_demab.requests, "get", lambda *_args, **_kwargs: _StubResponse(status_code)
    )


def test_a_missing_file_for_the_current_month_is_skipped(monkeypatch):
    _answer_with(monkeypatch, 404)
    assert bacen_demab._download("202612", is_current_month=True) is None


def test_a_missing_file_for_an_earlier_month_stops_the_run(monkeypatch):
    _answer_with(monkeypatch, 404)
    with pytest.raises(requests.HTTPError):
        bacen_demab._download("202611", is_current_month=False)


def test_a_server_error_for_the_current_month_still_raises(monkeypatch):
    _answer_with(monkeypatch, 500)
    with pytest.raises(requests.HTTPError):
        bacen_demab._download("202612", is_current_month=True)


def test_the_run_logs_and_skips_a_current_month_that_is_not_published(monkeypatch):
    sample = SAMPLE.read_bytes()
    today = date.today()
    current = f"{today.year:04d}{today.month:02d}"
    landed = []
    monkeypatch.setattr(bacen_demab, "months_to_fetch", lambda _extra, _today: ["200301", current])
    monkeypatch.setattr(
        bacen_demab,
        "_download",
        lambda code, *, is_current_month: None if is_current_month else sample,
    )
    monkeypatch.setattr(
        bacen_demab, "land_bronze", lambda series, df, mode: landed.append((df.height, mode)) or {}
    )
    series = load_registry().series["bacen_demab_trades"]
    with capture_logs() as logs:
        bacen_demab.ingest_bacen_demab(series)
    assert landed == [(SAMPLE_ROWS, "append")]
    assert any(entry["event"] == "bacen_demab_month_not_published" for entry in logs)


def test_a_blank_isin_stays_null_and_the_row_is_kept():
    text = SAMPLE.read_text(encoding="utf-8").splitlines()
    fields = text[1].split(";")
    fields[SOURCE_COLUMNS.index("CODIGO ISIN")] = ""
    row = parse_negotiations("\n".join([text[0], ";".join(fields)]).encode("latin-1")).row(
        0, named=True
    )
    assert row["isin"] is None
    assert row["bond_key"] == "LFT:2027-03-01"
