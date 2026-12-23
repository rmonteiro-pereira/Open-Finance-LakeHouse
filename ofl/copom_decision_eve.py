"""What Focus, DI futures and Copom options said on the eve of each Copom decision, beside what was decided."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from datetime import date
from operator import attrgetter
from typing import Literal, NamedTuple

from ofl.copom_options import DecisionChances, MissingChance
from ofl.copom_path import MeetingRate, MissingRate, SelicPath
from ofl.interest_rate_curve import basis_point_change, whole_basis_points

MissingEveRate = MissingRate | Literal["no_trade_date_before"]
MissingEveChance = MissingChance | Literal["no_price_for_decision", "no_trade_date_before"]


class SurveyForecast(NamedTuple):
    """The Focus median for one meeting, with the day the central bank published it."""

    survey_date: date
    published_date: date
    meeting: str
    median: float


class Decision(NamedTuple):
    """The target set at one meeting and the one before it."""

    meeting: str
    meeting_date: date
    target: float
    previous_target: float


class DecisionEve(NamedTuple):
    """What was known before the day of one decision. ``change`` is in basis points.

    ``forecast`` is None when no survey for the meeting was published before its day.
    """

    decision: Decision
    change: int
    forecast: SurveyForecast | None
    trade_date: date | None
    di_rate: float | None
    di_missing: MissingEveRate | None
    chance: float | None
    chance_missing: MissingEveChance | None


def decision_eves(
    decisions: Iterable[Decision],
    forecasts: Iterable[SurveyForecast],
    paths: Sequence[SelicPath],
    chances: Iterable[DecisionChances],
) -> list[DecisionEve]:
    """What Focus, the DI estimate and the options said before each decision.

    DI and options are of the last trade date before the meeting day, even when it has no value: an older
    one would pass for the eve. The survey is the last one already published, not the last one collected.
    """
    forecasts_by_meeting: dict[str, list[SurveyForecast]] = {}
    for forecast in forecasts:
        forecasts_by_meeting.setdefault(forecast.meeting, []).append(forecast)
    chances_by_day = {(row.trade_date, row.meeting): row for row in chances}
    return [
        _decision_eve(
            decision, forecasts_by_meeting.get(decision.meeting, []), paths, chances_by_day
        )
        for decision in decisions
    ]


def _decision_eve(
    decision: Decision,
    forecasts: Sequence[SurveyForecast],
    paths: Sequence[SelicPath],
    chances_by_day: Mapping[tuple[date, str], DecisionChances],
) -> DecisionEve:
    change = whole_basis_points(basis_point_change(decision.target, decision.previous_target))
    published = [each for each in forecasts if each.published_date < decision.meeting_date]
    forecast = max(published, key=attrgetter("survey_date"), default=None)
    earlier_paths = [path for path in paths if path.trade_date < decision.meeting_date]
    path = max(earlier_paths, key=attrgetter("trade_date"), default=None)
    if path is None:
        return DecisionEve(
            decision=decision,
            change=change,
            forecast=forecast,
            trade_date=None,
            di_rate=None,
            di_missing="no_trade_date_before",
            chance=None,
            chance_missing="no_trade_date_before",
        )
    di = _rate_of(decision.meeting, path)
    chance, chance_missing = _chance_of(
        change, chances_by_day.get((path.trade_date, decision.meeting))
    )
    return DecisionEve(
        decision=decision,
        change=change,
        forecast=forecast,
        trade_date=path.trade_date,
        di_rate=di.rate,
        di_missing=di.missing,
        chance=chance,
        chance_missing=chance_missing,
    )


def _rate_of(meeting: str, path: SelicPath) -> MeetingRate:
    for rate in path.rates:
        if rate.meeting == meeting:
            return rate
    raise ValueError(f"the Selic path of {path.trade_date} has no meeting {meeting}")


def _chance_of(
    change: int, options: DecisionChances | None
) -> tuple[float | None, MissingEveChance | None]:
    if options is None:
        return None, "no_options"
    if options.missing is not None:
        return None, options.missing
    price = dict(options.prices).get(change)
    return price, "no_price_for_decision" if price is None else None
