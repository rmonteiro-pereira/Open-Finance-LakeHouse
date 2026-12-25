"""B3's trading days and the known days on which its file lacked some contracts."""

from datetime import date

import pytest

from ofl.b3_trading_days import (
    is_trading_day,
    last_day_with_a_file_due,
    load_known_absences,
    trading_days,
)

# B3 published one daily file for each of its 248 sessions in this period.
CHECKED_PERIOD = (date(2025, 12, 19), date(2026, 12, 21))
CHECKED_SESSIONS = 248


def test_the_rule_gives_the_number_of_sessions_b3_really_had():
    assert len(trading_days(*CHECKED_PERIOD)) == CHECKED_SESSIONS


@pytest.mark.parametrize(
    ("day", "expected"),
    [
        (date(2025, 12, 23), True),
        (date(2025, 12, 24), False),  # banks open, B3 does not
        (date(2025, 12, 25), False),
        (date(2025, 12, 26), True),
        (date(2025, 12, 31), False),
        (date(2026, 2, 17), False),  # Carnival Tuesday
        (date(2026, 2, 18), True),  # Ash Wednesday
        (date(2026, 12, 19), False),  # Saturday
    ],
)
def test_b3_trades_on_bank_business_days_except_the_two_year_end_eves(day, expected):
    assert is_trading_day(day) is expected


@pytest.mark.parametrize(
    ("today", "due"),
    [
        (
            date(2026, 12, 17),
            date(2026, 12, 15),
        ),  # Thursday: Wednesday's file may still be on its way
        (date(2026, 12, 21), date(2026, 12, 17)),  # Monday, over a weekend
        (date(2026, 12, 29), date(2026, 12, 23)),  # over Christmas
    ],
)
def test_a_file_is_due_once_another_session_has_ended(today, due):
    assert last_day_with_a_file_due(today) == due


def test_the_known_absences_are_read_with_their_reasons():
    absences = load_known_absences()
    by_group = {absence.contract_group: absence for absence in absences}
    assert date(2026, 12, 15) in by_group["DAP"].days
    assert date(2026, 8, 18) in by_group["CPM"].days
    assert all(absence.reason for absence in absences)


@pytest.mark.parametrize(
    ("entry", "message"),
    [
        ("{file: F, reason: R, days: [2026-12-25]}", "does not trade on 2026-12-25"),
        ("{file: F, days: [2026-12-15]}", "reason"),
        ("{file: F, group: DAP, reason: R, days: [2026-12-15]}", "Extra inputs"),
    ],
)
def test_a_wrong_entry_is_refused(tmp_path, entry, message):
    source = tmp_path / "absences.yml"
    source.write_text(f"absences:\n  - {entry}\n")
    with pytest.raises(ValueError, match=message):
        load_known_absences(source)
