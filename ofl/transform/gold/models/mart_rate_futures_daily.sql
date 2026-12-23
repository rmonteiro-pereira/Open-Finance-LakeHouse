-- Every DI1 and DAP contract with a settlement rate, on every trade date, with its place on the curves.
-- Grain: `trade_date` x `symbol`. Rates are in percent a year over 252 business days.
--
-- `drawn_on_curve` is null for a contract that was not liquid or long enough to be drawn that day. `implied_inflation` is only on
-- DAP rows and `forward_rate` only on liquid January DI1 rows. Private: B3's data and what is computed from it is for the screen alone.
-- `rate_futures_day` is computed in ofl/rate_futures_curve.py.
SELECT
    trade_date,
    symbol,
    expiry,
    business_days,
    rate,
    contracts_traded,
    drawn_on_curve,
    implied_inflation,
    forward_rate
FROM rate_futures_day
ORDER BY trade_date, symbol
