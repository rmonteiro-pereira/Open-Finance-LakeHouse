"""Tesouro Direto buybacks and sales: parsing, aggregation and the privacy of investors."""

from datetime import date
from pathlib import Path

import polars as pl
import pytest

from ofl.attribution import ODBL, attribution
from ofl.registry import load_registry
from ofl.ingestion.tesouro_flows import BUYBACK, SALE, TesouroFlowError, parse_flow

FIXTURES = Path(__file__).parent / "fixtures" / "fixed_income"
# The sales sample holds three source rows, two of them for the same bond and day.
SALES_SAMPLE_BOND_DAYS = 2


def _buybacks() -> pl.DataFrame:
    return parse_flow((FIXTURES / "recompras_sample.csv").read_bytes(), BUYBACK)


def _sales() -> pl.DataFrame:
    return parse_flow((FIXTURES / "vendas_sample.csv").read_bytes(), SALE)


def test_buybacks_parse_comma_decimals_and_dates():
    row = _buybacks().filter(pl.col("bond_type") == "Tesouro Selic").row(0, named=True)
    assert row["date"] == date(2025, 12, 5)
    assert row["maturity"] == date(2031, 3, 1)
    assert row["quantity"] == pytest.approx(1822.15)
    assert row["value"] == pytest.approx(32454904.63)
    assert row["flow"] == "buyback"


def test_buybacks_have_no_unit_price():
    assert _buybacks()["unit_price"].null_count() == _buybacks().height


def test_sales_of_the_same_bond_and_day_are_added_up_with_a_weighted_price():
    old_selic = _sales().filter(pl.col("maturity") == date(2007, 1, 17)).row(0, named=True)
    assert _sales().height == SALES_SAMPLE_BOND_DAYS
    assert old_selic["quantity"] == pytest.approx(23.6)
    assert old_selic["value"] == pytest.approx(5167.16 + 25289.47)
    expected_price = (1291.79 * 4.0 + 1290.279591 * 19.6) / 23.6
    assert old_selic["unit_price"] == pytest.approx(expected_price)


def test_bond_key_joins_the_product_to_its_selic_acronym():
    keys = set(_buybacks()["bond_key"])
    assert "NTN-B:2055-05-15" in keys
    assert "LFT:2031-03-01" in keys
    assert "LTN:2032-01-01" in keys


def test_investor_level_columns_never_reach_the_output():
    with_investor = (FIXTURES / "vendas_sample.csv").read_text(encoding="utf-8").splitlines()
    rows = [with_investor[0] + ";Codigo do Investidor"]
    rows += [line + ";123456" for line in with_investor[1:]]
    parsed = parse_flow("\n".join(rows).encode("utf-8"), SALE)
    assert "Codigo do Investidor" not in parsed.columns
    assert not any("investor" in name.lower() for name in parsed.columns)


def test_a_file_of_another_dataset_is_refused_with_its_columns():
    wrong_file = b"Codigo do Investidor;Data da Operacao\n1;01/01/2026\n"
    with pytest.raises(TesouroFlowError, match="lacks the columns"):
        parse_flow(wrong_file, BUYBACK)


def test_each_flow_series_credits_its_own_dataset_under_odbl():
    buybacks = attribution("tesouro_flows", "tesouro_buybacks")
    sales = attribution("tesouro_flows", "tesouro_sales")
    assert buybacks.license == ODBL
    assert sales.license == ODBL
    assert buybacks.url != sales.url
    assert "f30db6e4-6123-416c-b094-be8dfc823601" in buybacks.url


def test_attribution_links_the_dataset_the_registry_collects():
    series = load_registry().series
    for key in ("tesouro_buybacks", "tesouro_sales"):
        assert series[key].extra["dataset_id"] in attribution("tesouro_flows", key).url
