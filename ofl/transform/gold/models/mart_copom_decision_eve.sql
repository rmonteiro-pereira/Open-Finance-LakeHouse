-- What was known on the last trade date before each Copom decision taken since 2025-12-19.
-- Grain: `meeting`. The decision itself is in `mart_copom_decisions`.
--
-- `chance` is the option price, in percent, of what was then decided, and `di_rate` the target estimated from DI futures.
-- `survey_date` names the last Focus survey published before the meeting day: read it in `fact_copom_expectation` with `meeting`.
-- A day without a value is not filled from an older one: `di_missing` and `chance_missing` say why.
-- Private: B3's data and what is computed from it is for the screen alone.
-- `copom_decision_eve` is computed in ofl/copom_expectations.py.
SELECT
    meeting,
    trade_date,
    survey_date,
    di_rate,
    di_missing,
    chance,
    chance_missing
FROM copom_decision_eve
ORDER BY right(meeting, 4), meeting
