-- What DI futures and Copom options said about every meeting ahead, on every trade date since 2025-12-19.
-- Grain: `trade_date` x `meeting`, named as in the Focus survey (`R1/2027`). Rates and chances are in percent.
--
-- `di_rate` is the Selic target estimated after the meeting, a smoothed estimate and not a quote. `largest_fit_error`, in basis
-- points, is the same on every row of a day. `cut`, `keep` and `hike` add up the option prices of each side as B3 published them,
-- so `total` may not be 100. `di_missing` and `chance_missing` say why a value is null. `meeting_date` is null while the calendar
-- was not public. Private: B3's data and what is computed from it is for the screen alone.
-- `copom_meeting_day` is computed in ofl/copom_expectations.py.
SELECT
    trade_date,
    meeting,
    meeting_date,
    di_rate,
    di_missing,
    largest_fit_error,
    cut,
    keep,
    hike,
    total,
    contracts_traded,
    chance_missing
FROM copom_meeting_day
ORDER BY trade_date, right(meeting, 4), meeting
