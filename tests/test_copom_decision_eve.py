"""What was known on the eve of a decision, on invented surveys, rates and chances."""

from datetime import date

import pytest

from ofl.copom_decision_eve import Decision, SurveyForecast, decision_eves
from ofl.copom_options import DecisionChances
from ofl.copom_path import MeetingRate, SelicPath

MEETING = "R2/2030"
MEETING_DATE = date(2030, 8, 7)
CUT = Decision(MEETING, MEETING_DATE, target=11.75, previous_target=12.0)
TWO_DAYS_BEFORE = date(2030, 8, 5)
EVE = date(2030, 8, 6)

FORECASTS = [
    SurveyForecast(date(2030, 7, 26), date(2030, 7, 29), "R3/2030", 11.5),
    SurveyForecast(date(2030, 7, 26), date(2030, 7, 29), MEETING, 11.75),
    SurveyForecast(date(2030, 7, 19), date(2030, 7, 22), MEETING, 11.9),
    # Published only on the meeting day.
    SurveyForecast(date(2030, 8, 2), MEETING_DATE, MEETING, 11.0),
]


def path(trade_date, rate, missing=None):
    next_meeting = MeetingRate("R3/2030", date(2030, 9, 18), 9.0, None)
    return SelicPath(
        trade_date, (next_meeting, MeetingRate(MEETING, MEETING_DATE, rate, missing)), ()
    )


def chances(trade_date, prices, missing=None, meeting=MEETING):
    return DecisionChances(
        trade_date, meeting, MEETING_DATE, prices, None, None, None, None, 0, missing
    )


PATHS = [path(TWO_DAYS_BEFORE, 11.6), path(EVE, 11.7), path(MEETING_DATE, 11.8)]
CHANCES = [
    chances(EVE, ((-25, 60.0),), meeting="R3/2030"),
    chances(TWO_DAYS_BEFORE, ((-25, 80.0), (0, 20.0))),
    chances(EVE, ((-25, 81.0), (0, 19.0))),
    chances(MEETING_DATE, ((-25, 82.0), (0, 18.0))),
]


def test_the_eve_is_the_last_date_before_the_meeting_day():
    [eve] = decision_eves([CUT], FORECASTS, PATHS, CHANCES)
    assert (eve.decision, eve.change, eve.trade_date) == (CUT, -25, EVE)
    assert (eve.forecast.survey_date, eve.forecast.median) == (date(2030, 7, 26), 11.75)
    assert (eve.di_rate, eve.di_missing) == (11.7, None)
    assert (eve.chance, eve.chance_missing) == (81.0, None)


def test_an_eve_without_values_is_not_filled_from_an_older_day():
    paths = [PATHS[0], path(EVE, None, "no_usable_contract")]
    [eve] = decision_eves([CUT], FORECASTS, paths, [CHANCES[1], chances(EVE, (), "no_options")])
    assert eve.trade_date == EVE
    assert (eve.di_rate, eve.di_missing) == (None, "no_usable_contract")
    assert (eve.chance, eve.chance_missing) == (None, "no_options")


def test_a_decision_without_a_price_of_its_own_says_so():
    [eve] = decision_eves([CUT], FORECASTS, PATHS, [chances(EVE, ((0, 99.0),))])
    assert (eve.chance, eve.chance_missing) == (None, "no_price_for_decision")


def test_a_decision_older_than_the_data_has_no_eve():
    [eve] = decision_eves([CUT], [], [], [])
    assert (eve.forecast, eve.trade_date) == (None, None)
    assert (eve.di_missing, eve.chance_missing) == ("no_trade_date_before", "no_trade_date_before")


def test_a_path_without_the_meeting_is_refused():
    incomplete = SelicPath(EVE, PATHS[1].rates[:1], ())
    with pytest.raises(ValueError, match="path of 2030-08-06 has no meeting R2/2030"):
        decision_eves([CUT], FORECASTS, [incomplete], CHANCES)
