-- The nominal (DI1) and real (DAP) curves at fixed terms: one row per trade date and term of 1, 2, 3, 4, 5, 7 and 10 years.
-- Grain: `trade_date` x `term_years`. Rates are in percent a year over 252 business days.
--
-- A term that no two contracts enclose keeps its row and its date, with a null rate: it is never extrapolated. On a day
-- without DAP every real rate and implied inflation is null. Private: B3's data and what is computed from it is for the screen alone.
-- `rate_futures_curve_term` is computed in ofl/rate_futures_curve.py.
SELECT
    trade_date,
    term_years,
    term_date,
    nominal_rate,
    real_rate,
    implied_inflation
FROM rate_futures_curve_term
ORDER BY trade_date, term_years
