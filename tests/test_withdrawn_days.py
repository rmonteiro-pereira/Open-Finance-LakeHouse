"""The list of days that a person took out of the lake on purpose."""

import pytest

from ofl.withdrawn_days import load_withdrawals


def test_the_withdrawals_of_the_repository_are_valid():
    assert isinstance(load_withdrawals(), list)


@pytest.mark.parametrize(
    ("entry", "message"),
    [
        ("{series: yahoo_eft, reason: R, days: [2026-12-18]}", "no series 'yahoo_eft'"),
        ("{series: yahoo_etf, days: [2026-12-18]}", "reason"),
        ("{series: yahoo_etf, reason: R, days: []}", "days"),
        ("{series: yahoo_etf, fund: X, reason: R, days: [2026-12-18]}", "Extra inputs"),
    ],
)
def test_a_wrong_withdrawal_is_refused(tmp_path, entry, message):
    source = tmp_path / "withdrawn.yml"
    source.write_text(f"withdrawals:\n  - {entry}\n")
    with pytest.raises(ValueError, match=message):
        load_withdrawals(source)
