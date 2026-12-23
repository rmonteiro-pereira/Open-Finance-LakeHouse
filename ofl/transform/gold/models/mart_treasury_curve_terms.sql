-- The Tesouro Direto curves at fixed terms: one row per trade date and term of 1, 2, 3, 4, 5, 7 and 10 years, since 2021-09-13.
-- Grain: `trade_date` x `term_years`. Rates are in percent a year over 252 business days.
--
-- A term that no two bonds without coupons enclose keeps its row and its date, with a null rate: it is never extrapolated.
-- `treasury_curve_term` is computed in ofl/treasury_curve.py from the rows of Tesouro Direto alone.
SELECT
    trade_date,
    term_years,
    term_date,
    nominal_rate,
    real_rate,
    implied_inflation
FROM treasury_curve_term
ORDER BY trade_date, term_years
