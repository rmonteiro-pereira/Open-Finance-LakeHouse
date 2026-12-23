-- Change this check together with assert_rate_futures_curve_terms_are_bracketed.sql: only the source of the vertices differs.
--
-- Every rate at a fixed term must be an interpolation between two bonds, and every term two bonds enclose must have one.
-- Every trade date must have a row for each of the seven terms, even when no rate exists there.
--
-- With a constant forward rate between two bonds, the rate at a term always lies between the rates of those two.
-- The neighbours are found again here from the bonds without coupons, apart from the code that interpolated.
-- The tolerance of 1e-9 percentage points is floating-point slack.
WITH vertices AS (
    SELECT
        trade_date,
        CASE split_part(bond_key, ':', 1) WHEN 'LTN' THEN 'nominal' ELSE 'real' END AS curve,
        business_days,
        rate
    FROM treasury_bond_day
    WHERE split_part(bond_key, ':', 1) IN ('LTN', 'NTN-B Principal')
      AND maturity - trade_date >= 30
),
expected_terms AS (
    SELECT trade_date, term_years
    FROM (SELECT DISTINCT trade_date FROM treasury_bond_day)
    CROSS JOIN (VALUES (1), (2), (3), (4), (5), (7), (10)) AS fixed_terms(term_years)
),
terms AS (
    SELECT trade_date, term_years, term_years * 252 AS business_days, 'nominal' AS curve, nominal_rate AS rate
    FROM mart_treasury_curve_terms
    UNION ALL
    SELECT trade_date, term_years, term_years * 252 AS business_days, 'real' AS curve, real_rate AS rate
    FROM mart_treasury_curve_terms
),
neighbours AS (
    SELECT
        terms.*,
        shorter.rate AS shorter_rate,
        longer.rate AS longer_rate
    FROM terms
    ASOF LEFT JOIN vertices AS shorter
        ON shorter.trade_date = terms.trade_date AND shorter.curve = terms.curve AND shorter.business_days <= terms.business_days
    ASOF LEFT JOIN vertices AS longer
        ON longer.trade_date = terms.trade_date AND longer.curve = terms.curve AND longer.business_days >= terms.business_days
),
failures AS (
    SELECT
        trade_date,
        term_years,
        curve,
        CASE
            WHEN rate IS NOT NULL AND (shorter_rate IS NULL OR longer_rate IS NULL) THEN 'extrapolated'
            WHEN rate IS NULL AND shorter_rate IS NOT NULL AND longer_rate IS NOT NULL THEN 'missing_rate'
            WHEN rate < least(shorter_rate, longer_rate) - 1e-9 THEN 'rate_outside_its_neighbours'
            WHEN rate > greatest(shorter_rate, longer_rate) + 1e-9 THEN 'rate_outside_its_neighbours'
        END AS failure_reason
    FROM neighbours
    UNION ALL
    SELECT trade_date, term_years, 'implied' AS curve, 'implied_inflation_without_both_rates' AS failure_reason
    FROM mart_treasury_curve_terms
    WHERE (implied_inflation IS NULL) <> (nominal_rate IS NULL OR real_rate IS NULL)
    UNION ALL
    SELECT trade_date, term_years, 'all' AS curve, 'repeated_term' AS failure_reason
    FROM mart_treasury_curve_terms
    GROUP BY trade_date, term_years
    HAVING count(*) > 1
    UNION ALL
    SELECT trade_date, term_years, 'all' AS curve, 'missing_term' AS failure_reason
    FROM expected_terms
    ANTI JOIN mart_treasury_curve_terms USING (trade_date, term_years)
)
SELECT *
FROM failures
WHERE failure_reason IS NOT NULL
