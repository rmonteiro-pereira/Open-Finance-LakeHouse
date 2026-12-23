-- The curves must rest on every settlement rate of DI1 and DAP and on nothing else.
--
-- Both marts run this check, because a single missing contract also moves the rates at the fixed terms around it.
-- With no DI1 at all there is no curve to show, so that is a failure of its own: empty marts would replace the last good ones.
WITH published AS (
    SELECT date AS trade_date, symbol, settlement_rate AS rate
    FROM fact_derivatives_quote
    WHERE settlement_rate IS NOT NULL
      AND regexp_full_match(symbol, '(DI1|DAP)[FGHJKMNQUVXZ][0-9]{2}')
),
used AS (
    SELECT trade_date, symbol, rate
    FROM rate_futures_day
)
SELECT *, 'not_a_b3_settlement' AS failure_reason
FROM (SELECT * FROM used EXCEPT SELECT * FROM published)
UNION ALL
SELECT *, 'settlement_left_out' AS failure_reason
FROM (SELECT * FROM published EXCEPT SELECT * FROM used)
UNION ALL
SELECT NULL AS trade_date, NULL AS symbol, NULL AS rate, 'no_settlements' AS failure_reason
WHERE NOT EXISTS (SELECT * FROM published WHERE symbol LIKE 'DI1%')
