-- A second row for the same bond and day would draw two points where the page expects one.
SELECT
    trade_date,
    bond_key,
    count(*) AS copies
FROM mart_treasury_bond_daily
GROUP BY trade_date, bond_key
HAVING count(*) > 1
