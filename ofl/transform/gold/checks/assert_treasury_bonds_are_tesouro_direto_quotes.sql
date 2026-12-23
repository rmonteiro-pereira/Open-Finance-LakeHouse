-- The curves must rest on every quote of Tesouro Direto since their first day and on nothing else.
--
-- `fact_treasury` also holds ANBIMA rows, which are private, while both Tesouro marts are open. Both run this check,
-- because a single foreign bond also moves the rates at the fixed terms around it.
-- With no quote at all there is nothing to compare, so that is a failure of its own: empty marts would replace the last good ones.
WITH published AS (
    SELECT
        quote.date AS trade_date,
        COALESCE(family.bond_family, quote.bond) || ':' || strftime(quote.maturity, '%Y-%m-%d') AS bond_key,
        quote.sell_rate AS rate
    FROM fact_treasury AS quote
    LEFT JOIN dim_bond_family AS family ON family.tesouro_product = quote.bond
    WHERE quote.source = 'tesouro_direto'
      AND quote.sell_rate IS NOT NULL
      AND quote.maturity > quote.date
      AND quote.date >= DATE '2021-09-13'
),
used AS (
    SELECT trade_date, bond_key, rate
    FROM treasury_bond_day
)
SELECT *, 'not_a_tesouro_direto_quote' AS failure_reason
FROM (SELECT * FROM used EXCEPT SELECT * FROM published)
UNION ALL
SELECT *, 'quote_left_out' AS failure_reason
FROM (SELECT * FROM published EXCEPT SELECT * FROM used)
UNION ALL
SELECT NULL AS trade_date, NULL AS bond_key, NULL AS rate, 'no_quotes' AS failure_reason
WHERE NOT EXISTS (SELECT * FROM published)
