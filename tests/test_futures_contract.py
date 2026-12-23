"""The expiry of a DI1 or DAP contract follows from its code and the bank holidays."""

from datetime import date

import pytest

from ofl.futures_contract import (
    MONTH_LETTERS,
    contract_month,
    dap_expiry,
    di_expiry,
    di_expiry_table,
)


@pytest.mark.parametrize(
    ("symbol", "expiry"),
    [
        ("DI1J27", date(2027, 4, 1)),  # the 1st is a plain Thursday
        ("DI1Q27", date(2027, 8, 2)),  # the 1st is a Sunday
        ("DI1F29", date(2029, 1, 2)),  # New Year on a Monday
        ("DI1F27", date(2027, 1, 4)),  # New Year on a Friday, then the weekend
        ("DI1K26", date(2026, 5, 4)),  # Labour Day on a Friday, then the weekend
        ("DI1X26", date(2026, 11, 3)),  # a Sunday, then All Souls on the Monday
        ("DI1H22", date(2022, 3, 2)),  # Carnival Tuesday on the 1st
        ("DI1H25", date(2025, 3, 5)),  # a weekend, then Carnival Monday and Tuesday
        ("DI1M51", date(2051, 6, 2)),  # Corpus Christi on the 1st
    ],
)
def test_a_di_contract_expires_on_the_first_business_day_of_its_month(symbol, expiry):
    assert di_expiry(symbol) == expiry


@pytest.mark.parametrize(
    "symbol", ["", "DI1", "DI1A27", "DI1F7", "DI1F027", "DI1F27C", "di1f27", "DOLF27", "DI1F٢٧"]
)
def test_a_malformed_or_foreign_code_has_no_expiry(symbol):
    assert di_expiry(symbol) is None
    assert dap_expiry(symbol.replace("DI1", "DAP")) is None


@pytest.mark.parametrize(
    ("symbol", "expiry"),
    [
        ("DAPF27", date(2027, 1, 15)),  # the 15th is a plain Friday
        ("DAPK27", date(2027, 5, 17)),  # the 15th is a Saturday
        ("DAPX27", date(2027, 11, 16)),  # Republic on a Monday
        ("DAPG26", date(2026, 2, 18)),  # a Sunday, then Carnival Monday and Tuesday
    ],
)
def test_a_dap_contract_expires_on_the_15th_or_the_next_business_day(symbol, expiry):
    assert dap_expiry(symbol) == expiry


def test_the_code_gives_the_year_and_month_of_its_own_product_only():
    assert contract_month("DI1V31", "DI1") == (2031, 10)
    assert contract_month("DAPF27", "DAP") == (2027, 1)
    assert contract_month("DAPF27", "DI1") is None


def test_each_product_has_its_own_rule():
    assert di_expiry("DAPF27") is None
    assert dap_expiry("DI1F27") is None


def test_the_table_holds_each_code_once_with_an_expiry():
    table = di_expiry_table()
    assert table.height == table["symbol"].n_unique() == len(MONTH_LETTERS) * 100
    assert table["expiration_date"].null_count() == 0
