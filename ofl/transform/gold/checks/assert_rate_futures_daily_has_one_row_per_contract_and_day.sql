-- A second row for the same contract and day would draw two points where the page expects one.
SELECT
    trade_date,
    symbol,
    count(*) AS copies
FROM mart_rate_futures_daily
GROUP BY trade_date, symbol
HAVING count(*) > 1
