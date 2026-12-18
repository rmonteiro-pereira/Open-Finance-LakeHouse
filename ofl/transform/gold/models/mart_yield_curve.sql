-- Yield curve: Tesouro Direto sell yields by bond and tenor over time.
-- `bond_key` (bond_family:maturity, see ofl/bond_identity.py) joins the secondary-market and flow marts.
SELECT
    quote.date,
    quote.bond,
    quote.maturity,
    date_diff('day', quote.date, quote.maturity) / 365.25 AS years_to_maturity,
    quote.sell_rate AS yield,
    quote.buy_rate,
    quote.sell_price,
    CASE
        WHEN quote.bond ILIKE '%IPCA%'      THEN 'ipca_plus'
        WHEN quote.bond ILIKE '%Prefixado%' THEN 'prefixado'
        WHEN quote.bond ILIKE '%Selic%'     THEN 'selic'
        ELSE 'other'
    END AS bond_type,
    COALESCE(family.bond_family, quote.bond) || ':' || strftime(quote.maturity, '%Y-%m-%d') AS bond_key,
    quote.source
FROM fact_treasury AS quote
LEFT JOIN dim_bond_family AS family ON family.tesouro_product = quote.bond
WHERE quote.sell_rate IS NOT NULL
  AND quote.maturity > quote.date
ORDER BY quote.date, years_to_maturity;
