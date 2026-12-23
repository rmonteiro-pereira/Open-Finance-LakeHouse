-- Every trade date must have one row for each meeting ahead, dated only once its calendar was public, with a value or a reason.
--
-- The meetings expected are found again here from the calendar and the settlements, apart from the code that calculated the rows.
-- A fit that misses a contract by more than 3 basis points (MAXIMUM_FIT_ERROR in ofl/copom_path.py) must have no rate.
-- Each option price must be between 0 and 100. The sum of a side may pass 100, because the prices are kept as published.
WITH expected AS (
    SELECT
        days.trade_date,
        meetings.meeting,
        CASE
            WHEN year(meetings.meeting_date) <= year(days.trade_date) OR meetings.calendar_published <= days.trade_date
            THEN meetings.meeting_date
        END AS meeting_date
    FROM (
        SELECT DISTINCT date AS trade_date
        FROM fact_derivatives_quote
        WHERE settlement_rate IS NOT NULL
          AND regexp_full_match(symbol, 'DI1[FGHJKMNQUVXZ][0-9]{2}')
          AND date >= DATE '2025-12-19'
    ) AS days
    JOIN dim_copom_meeting AS meetings ON meetings.effective_date > days.trade_date
),
failures AS (
    SELECT trade_date, meeting, 'missing_meeting' AS failure_reason
    FROM expected
    ANTI JOIN mart_copom_meeting_daily USING (trade_date, meeting)
    UNION ALL
    SELECT trade_date, meeting, 'repeated_meeting' AS failure_reason
    FROM mart_copom_meeting_daily
    GROUP BY trade_date, meeting
    HAVING count(*) > 1
    UNION ALL
    SELECT trade_date, meeting, 'wrong_meeting_date' AS failure_reason
    FROM mart_copom_meeting_daily AS stored
    JOIN expected USING (trade_date, meeting)
    WHERE stored.meeting_date IS DISTINCT FROM expected.meeting_date
    UNION ALL
    SELECT
        trade_date,
        meeting,
        CASE
            WHEN (di_rate IS NULL) = (di_missing IS NULL) THEN 'rate_and_reason_disagree'
            WHEN (total IS NULL) = (chance_missing IS NULL) THEN 'chance_and_reason_disagree'
            WHEN largest_fit_error > 3 AND di_rate IS NOT NULL THEN 'rate_of_a_poor_fit'
        END AS failure_reason
    FROM mart_copom_meeting_daily
    UNION ALL
    SELECT trade_date, meeting, 'price_is_not_a_chance' AS failure_reason
    FROM copom_option_price
    WHERE price NOT BETWEEN 0 AND 100
)
SELECT *
FROM failures
WHERE failure_reason IS NOT NULL
