"""The expiry rules of B3 futures, checked on months where a weekend, a holiday or the year end moves the date."""

from datetime import date

import pytest

from ofl.futures_expiry import (
    FIRST_YEAR,
    FUTURES_RULES,
    LAST_YEAR,
    OPTIONS,
    OPTIONS_RULES,
    futures_expiry_table,
)


@pytest.fixture(scope="module")
def expiries():
    table = futures_expiry_table()
    return {(month, kind): expiry for month, kind, _asset, expiry in table.iter_rows()}


@pytest.mark.parametrize(
    ("month_contract", "kind", "expiry"),
    [
        ("DOLJ27", "F", date(2027, 4, 1)),  # the 1st is a plain Thursday
        ("DOLF27", "C", date(2027, 1, 4)),  # New Year on a Friday, then the weekend
        ("WDOX26", "F", date(2026, 11, 3)),  # a Sunday, then All Souls on the Monday
        ("DAPZ26", "F", date(2026, 12, 15)),  # the 15th is a plain Tuesday
        ("DAPX26", "F", date(2026, 11, 16)),  # the 15th is a Sunday and a holiday
        ("CCMK27", "P", date(2027, 5, 17)),  # the 15th is a Saturday
        ("INDZ26", "F", date(2026, 12, 16)),  # the Wednesday after the 15th
        ("WINJ28", "F", date(2028, 4, 12)),  # the earliest possible Wednesday
        ("INDV28", "F", date(2028, 10, 18)),  # the latest possible Wednesday
        ("BGIF27", "F", date(2027, 1, 29)),  # the month ends on a Sunday
        ("BGIZ26", "C", date(2026, 12, 30)),  # B3 does not open on 31 December
    ],
)
def test_the_month_expires_on_the_day_of_its_rule(expiries, month_contract, kind, expiry):
    assert expiries[month_contract, kind] == expiry


@pytest.mark.parametrize("missing", [("ICFK28", "F"), ("GLDF27", "F"), ("DAPF27", "C"), ("IDIF27", "F"), ("DOLZ25", "F")])
def test_a_month_without_a_confirmed_rule_is_not_in_the_table(expiries, missing):
    assert missing not in expiries


def test_the_table_holds_each_month_and_kind_once():
    months = 12 * (LAST_YEAR - FIRST_YEAR + 1)
    futures = sum(len(assets) for assets in FUTURES_RULES.values())
    options = sum(len(assets) for assets in OPTIONS_RULES.values()) * len(OPTIONS)
    table = futures_expiry_table()
    assert table.height == (futures + options) * months
    assert table.select("month_contract", "kind").n_unique() == table.height
