-- mart_futures_curve — daily futures term structure across the FINANCIAL
-- (DI1, DOL, IND, WIN, WDO...) and AGRIBUSINESS (boi, milho, café, soja...)
-- contracts. Joins consolidated quotes to open interest and the instrument
-- registry (maturity, multiplier). Grain: symbol x date.
--
-- `asset`/`expiration_code` come from the open-interest fact (covers expired
-- contracts in history); `maturity`/`multiplier` come from the latest instrument
-- snapshot, which only knows the contracts listed on its day. A DI1 contract missing
-- there takes its maturity from its code (`dim_di_expiry`, see ofl/di_contract.py).
-- `mart_di_curve_points` resolves the expiry of a DI1 contract the same way: change both together.
-- Any other missing contract takes the maturity its month already has in the register (a new strike of a
-- listed month), then the one a rule gives (`dim_futures_expiry`, see ofl/futures_expiry.py). Futures, calls
-- and puts are looked up apart, because an option may expire before its future.
-- With neither, the maturity is null and the contract keeps its price/OI rows.
WITH q AS (
    SELECT symbol, date, segment, last_price, settlement_price, settlement_rate,
           ref_price, contracts, notional
    FROM fact_derivatives_quote
),
oi AS (
    SELECT symbol, date, asset, expiration_code, open_interest, open_interest_var
    FROM fact_open_interest
),
inst AS (
    SELECT
        symbol,
        registered.asset AS asset_i,
        coalesce(registered.expiration_date, computed.expiration_date) AS expiration_date,
        registered.contract_multiplier,
        registered.trading_ccy
    FROM dim_instrument registered
    FULL JOIN dim_di_expiry computed USING (symbol)
),
-- The month a contract belongs to: DOLF27C005550 is a call (C) of DOLF27. Codes of another shape are left out.
contract_month AS (
    SELECT symbol, code.month_contract, coalesce(nullif(code.kind, ''), 'F') AS kind
    FROM (
        SELECT
            symbol,
            regexp_extract(
                symbol,
                '^([A-Z0-9]{3,6}?[FGHJKMNQUVXZ][0-9]{2})(?:([CP])[0-9]+)?$',
                ['month_contract', 'kind']
            ) AS code
        FROM (SELECT symbol FROM q UNION SELECT symbol FROM dim_instrument)
    )
    WHERE code.month_contract <> ''
),
-- A month whose contracts disagree on the date or the asset answers nothing.
registered_month AS (
    SELECT
        month_contract,
        kind,
        min(asset)           AS asset,
        min(expiration_date) AS expiration_date
    FROM dim_instrument
    JOIN contract_month USING (symbol)
    GROUP BY month_contract, kind
    HAVING count(DISTINCT expiration_date) = 1 AND count(DISTINCT asset) = 1
),
by_month AS (
    SELECT
        contract_month.symbol,
        coalesce(registered_month.asset, by_rule.asset) AS asset,
        coalesce(registered_month.expiration_date, by_rule.expiration_date) AS expiration_date
    FROM contract_month
    LEFT JOIN registered_month USING (month_contract, kind)
    LEFT JOIN dim_futures_expiry by_rule USING (month_contract, kind)
)
SELECT
    q.date,
    coalesce(oi.asset, inst.asset_i, by_month.asset) AS asset,
    q.symbol,
    oi.expiration_code,
    coalesce(inst.expiration_date, by_month.expiration_date) AS maturity,
    date_diff('day', q.date, coalesce(inst.expiration_date, by_month.expiration_date)) AS days_to_maturity,
    q.segment,
    q.last_price,
    q.settlement_price,
    q.settlement_rate,
    q.ref_price,
    q.contracts,
    q.notional,
    oi.open_interest,
    oi.open_interest_var,
    inst.contract_multiplier,
    inst.trading_ccy
FROM q
LEFT JOIN oi       ON oi.symbol = q.symbol AND oi.date = q.date
LEFT JOIN inst     ON inst.symbol = q.symbol
LEFT JOIN by_month ON by_month.symbol = q.symbol
ORDER BY asset, q.date, maturity;
