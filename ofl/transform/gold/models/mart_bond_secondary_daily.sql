-- Secondary-market trades of federal bonds registered in Selic (BCB Demab), one row per bond and day.
-- `value` is the reported traded value when the file has one and quantity x average price otherwise;
-- `value_is_derived` says which. Rates are null where the source leaves them blank (not every bond has them).
-- `bond_key` (bond_family:maturity, see ofl/bond_identity.py) joins mart_treasury_flow_daily and mart_yield_curve.
SELECT
    date,
    bond_key,
    bond_family,
    isin,
    maturity,
    trades,
    quantity,
    value,
    value_is_derived,
    price_min,
    price_avg,
    price_max,
    rate_min,
    rate_avg,
    rate_max,
    brokered_trades,
    brokered_quantity
FROM fact_bond_trade
ORDER BY date, bond_key, isin;
