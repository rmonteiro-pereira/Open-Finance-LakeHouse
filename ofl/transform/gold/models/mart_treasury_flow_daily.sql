-- Tesouro Direto sales to investors and buybacks from them, one row per bond and day.
-- Quantity and value come from the source files; the sale unit price is the average weighted by quantity.
-- A day with only one kind of flow has nulls for the other. `bond_key` (bond_family:maturity, see ofl/bond_identity.py) joins
-- mart_bond_secondary_daily and mart_yield_curve.
SELECT
    date,
    bond_key,
    max(bond_family) AS bond_family,
    max(bond_type)   AS bond_type,
    max(maturity)    AS maturity,
    sum(quantity) FILTER (WHERE flow = 'sale')     AS sale_quantity,
    sum(value)    FILTER (WHERE flow = 'sale')     AS sale_value,
    max(unit_price) FILTER (WHERE flow = 'sale')   AS sale_unit_price,
    sum(quantity) FILTER (WHERE flow = 'buyback')  AS buyback_quantity,
    sum(value)    FILTER (WHERE flow = 'buyback')  AS buyback_value
FROM fact_treasury_flow
GROUP BY date, bond_key
ORDER BY date, bond_key;
