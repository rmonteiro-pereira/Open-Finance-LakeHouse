-- Each price must be a chance between 0 and 100, for one change of one meeting, and the prices of a meeting must make its total.
--
-- `copom_meeting_day` is read instead of its mart, which a failed check of its own may have withheld.
WITH meetings AS (
    SELECT
        trade_date,
        meeting,
        CASE
            WHEN count(change) > count(DISTINCT change) THEN 'repeated_change'
            WHEN min(price) < 0 OR max(price) > 100 THEN 'price_is_not_a_chance'
            WHEN abs(coalesce(sum(price), 0) - coalesce(max(total), 0)) > 1e-9 THEN 'prices_do_not_make_the_total'
        END AS failure_reason
    FROM copom_meeting_day
    FULL JOIN mart_copom_option_prices USING (trade_date, meeting)
    GROUP BY trade_date, meeting
)
SELECT *
FROM meetings
WHERE failure_reason IS NOT NULL
