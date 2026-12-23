"""Curve calculations on invented contracts and rates, chosen so that the answers can be worked by hand."""

from datetime import date
from decimal import Decimal

import pytest

from ofl.interest_rate_curve import (
    FuturesQuote,
    Vertex,
    basis_point_change,
    curve_quotes,
    curve_vertices,
    forward_rate,
    forward_rates,
    implied_inflation,
    implied_inflation_at,
    january_di_quotes,
    liquid_quotes,
    rate_at,
    whole_basis_points,
)

TRADE_DATE = date(2030, 3, 11)

# 100 grows to 121 in one year and, at 10% a year from then on, to 146.41 in three.
ONE_YEAR = Vertex(252, 21.0)
THREE_YEARS = Vertex(756, (1.4641 ** (1 / 3) - 1) * 100)
CURVE = [ONE_YEAR, THREE_YEARS]


def test_the_forward_rate_is_the_growth_between_two_terms():
    assert forward_rate(ONE_YEAR, THREE_YEARS) == pytest.approx(10.0, abs=1e-9)


def test_the_first_step_of_a_curve_is_its_first_rate():
    assert forward_rates(CURVE) == [21.0, pytest.approx(10.0, abs=1e-9)]
    assert forward_rates([ONE_YEAR]) == [21.0]
    assert forward_rates([]) == []


@pytest.mark.parametrize("far", [Vertex(252, 12.0), Vertex(251, 12.0)])
def test_a_period_without_length_has_no_forward_rate(far):
    with pytest.raises(ValueError, match="no period from 252"):
        forward_rate(ONE_YEAR, far)


def test_a_rate_between_vertices_grows_at_the_forward_rate():
    # After two years 100 is 121 x 1.10 = 133.10. A straight line between the rates would give another number.
    assert rate_at(CURVE, 504) == pytest.approx((1.331**0.5 - 1) * 100, abs=1e-9)


def test_a_vertex_returns_its_quoted_rate_exactly():
    curve = [Vertex(100, 13.655), Vertex(258, 13.528), Vertex(506, 13.371)]
    assert [rate_at(curve, vertex.business_days) for vertex in curve] == [13.655, 13.528, 13.371]


@pytest.mark.parametrize("business_days", [1, 251, 757, 2520])
def test_there_is_no_rate_outside_the_curve(business_days):
    assert rate_at(CURVE, business_days) is None


def test_a_single_vertex_answers_only_for_its_own_term():
    assert rate_at([ONE_YEAR], 252) == ONE_YEAR.rate
    assert rate_at([ONE_YEAR], 251) is None
    assert rate_at([ONE_YEAR], 253) is None


def test_an_empty_day_has_no_rate():
    assert rate_at([], 252) is None


def test_implied_inflation_divides_the_two_growths():
    # 1.155 / 1.05 = 1.10
    assert implied_inflation(15.5, 5.0) == pytest.approx(10.0, abs=1e-9)


def test_implied_inflation_needs_both_curves_at_the_term():
    nominal = [Vertex(252, 15.5), Vertex(504, 15.5)]
    real = [Vertex(504, 5.0), Vertex(756, 5.0)]
    assert implied_inflation_at(nominal, real, 504) == pytest.approx(10.0, abs=1e-9)
    assert implied_inflation_at(nominal, real, 252) is None
    assert implied_inflation_at(nominal, real, 756) is None
    assert implied_inflation_at(nominal, [], 504) is None


def quote(symbol, expiry, contracts_traded=0):
    return FuturesQuote(symbol, expiry, 10.0, contracts_traded)


def symbols(quotes):
    return [each.symbol for each in quotes]


def test_the_curve_keeps_every_contract_with_the_minimum_term_by_expiry():
    quotes = [
        quote("DI1X30", date(2030, 11, 1)),
        quote("DI1K30", date(2030, 4, 10)),  # 30 days
        quote("DI1J30", date(2030, 4, 9)),  # 29 days
        quote("DAPH31", date(2031, 3, 11)),  # 365 days
        quote("DAPG31", date(2031, 3, 10)),  # 364 days
    ]
    assert symbols(curve_quotes(quotes, "DI1", TRADE_DATE)) == ["DI1K30", "DI1X30"]
    assert symbols(curve_quotes(quotes, "DAP", TRADE_DATE)) == ["DAPH31"]


def test_the_vertices_count_the_days_known_on_the_trade_date():
    # From Monday 18 November 2024 to Monday 23 December there are five weeks, one of them with the 20 November holiday.
    contracts = [
        FuturesQuote("DI1Z24", date(2024, 12, 23), 12.0, 0),
        FuturesQuote("DI1X24", date(2024, 11, 18), 11.0, 0),
    ]
    before_the_law = date(2023, 12, 22)
    days_between_expiries = []
    for trade_date in (before_the_law, date(2023, 12, 26)):
        near, far = curve_vertices(contracts, "DI1", trade_date)
        assert [near.rate, far.rate] == [11.0, 12.0]
        days_between_expiries.append(far.business_days - near.business_days)
    assert days_between_expiries == [25, 24]
    assert curve_vertices([], "DI1", before_the_law) == []


def test_liquid_di_contracts_are_quarterly_with_ten_thousand_traded():
    quotes = [
        quote("DI1F31", date(2031, 1, 2), 10_000),
        quote("DI1J31", date(2031, 4, 1), 10_000),
        quote("DI1N31", date(2031, 7, 1), 10_000),
        quote("DI1V31", date(2031, 10, 1), 10_000),
        quote("DI1F32", date(2032, 1, 2), 9_999),
        quote("DI1X31", date(2031, 11, 3), 500_000),  # November is not quarterly
        quote("DI1J30", date(2030, 4, 1), 500_000),  # under 30 days
    ]
    assert symbols(liquid_quotes(quotes, "DI1", TRADE_DATE)) == [
        "DI1F31",
        "DI1J31",
        "DI1N31",
        "DI1V31",
    ]
    assert symbols(january_di_quotes(quotes, TRADE_DATE)) == ["DI1F31"]


def test_liquid_dap_contracts_have_one_thousand_traded_in_any_month():
    quotes = [
        quote("DAPK32", date(2032, 5, 17), 1_000),
        quote("DAPQ32", date(2032, 8, 16), 999),
        quote("DAPQ30", date(2030, 8, 15), 50_000),  # under a year
    ]
    assert symbols(liquid_quotes(quotes, "DAP", TRADE_DATE)) == ["DAPK32"]


def test_a_day_without_trades_has_a_curve_and_no_liquid_contract():
    quotes = [quote("DI1F31", date(2031, 1, 2)), quote("DI1F32", date(2032, 1, 2))]
    assert symbols(curve_quotes(quotes, "DI1", TRADE_DATE)) == ["DI1F31", "DI1F32"]
    assert liquid_quotes(quotes, "DI1", TRADE_DATE) == []
    assert curve_quotes([], "DAP", TRADE_DATE) == []


@pytest.mark.parametrize(
    ("rate", "earlier_rate", "exact", "whole"),
    [
        (10.105, 11.34, "-123.5", -124),
        (11.34, 10.105, "123.5", 124),
        (1.005, 1.0, "0.5", 1),  # as binary floats, 0.49999999999998934
        (10.104, 11.34, "-123.6", -124),
        (10.106, 11.34, "-123.4", -123),
        (10.0, 10.0, "0", 0),
        (10.00499999999999, 10.0, "0.5", 1),  # noise of a computed rate
    ],
)
def test_half_a_basis_point_rounds_away_from_zero(rate, earlier_rate, exact, whole):
    change = basis_point_change(rate, earlier_rate)
    assert change == Decimal(exact)
    assert whole_basis_points(change) == whole
