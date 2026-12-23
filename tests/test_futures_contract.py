"""The expiry of a DI1 contract follows from its code and the bank holidays."""

from datetime import date

import pytest

from ofl.futures_contract import MONTH_LETTERS, di_expiry, di_expiry_table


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
def test_a_contract_expires_on_the_first_business_day_of_its_month(symbol, expiry):
    assert di_expiry(symbol) == expiry


@pytest.mark.parametrize(
    "symbol", ["", "DI1", "DI1A27", "DI1F7", "DI1F027", "DI1F27C", "di1f27", "DOLF27", "DI1F٢٧"]
)
def test_a_malformed_or_foreign_code_has_no_expiry(symbol):
    assert di_expiry(symbol) is None


def test_the_table_holds_each_code_once_with_an_expiry():
    table = di_expiry_table()
    assert table.height == table["symbol"].n_unique() == len(MONTH_LETTERS) * 100
    assert table["expiration_date"].null_count() == 0
