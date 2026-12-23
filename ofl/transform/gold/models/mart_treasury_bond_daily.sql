-- Every Tesouro Direto bond on every trade date it was quoted since 2021-09-13, with its place on the curves.
-- Grain: `trade_date` x `bond_key`. Rates are in percent a year over 252 business days.
--
-- `drawn_on_curve` is null for a bond drawn on neither curve, and `implied_inflation` and `forward_rate` are null where the bond has none.
-- `first_quote_date` looks at the whole source, which starts in 2004, although the rows here start on 2021-09-13.
-- `treasury_bond_day` is computed in ofl/treasury_curve.py from the rows of Tesouro Direto alone.
SELECT
    trade_date,
    bond_key,
    maturity,
    business_days,
    rate,
    drawn_on_curve,
    implied_inflation,
    forward_rate,
    first_quote_date
FROM treasury_bond_day
ORDER BY trade_date, bond_key
