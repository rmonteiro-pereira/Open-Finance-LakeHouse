-- The reference price of every Copom option, read as the chance of one change of the Selic target, since 2025-12-19.
-- Grain: `trade_date` x `meeting` x `change`. `change` is in basis points, 0 to keep the target, and `price` in percent.
--
-- A meeting without prices has no row here: `mart_copom_meeting_daily` keeps it with the reason. A price of zero was published.
-- Private: B3's data and what is computed from it is for the screen alone.
-- `copom_option_price` is computed in ofl/copom_expectations.py.
SELECT
    trade_date,
    meeting,
    change,
    price
FROM copom_option_price
ORDER BY trade_date, right(meeting, 4), meeting, change
