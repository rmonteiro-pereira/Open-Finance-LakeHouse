-- Every decision taken since the first trade date must have one row, from a day before the meeting, with a value or a reason.
-- Focus covers every one of them, so a row without its survey means that the source is missing or has lost days.
--
-- `copom_meeting_day` is read instead of its mart, which a failed check of its own may have withheld.
WITH decided AS (
    SELECT meetings.meeting, meetings.meeting_date
    FROM dim_copom_meeting AS meetings
    JOIN fact_observation AS target ON target.series_id = 'selic_meta' AND target.date = meetings.effective_date
    WHERE meetings.meeting_date > DATE '2025-12-19'
),
failures AS (
    SELECT meeting, 'missing_decision' AS failure_reason
    FROM decided
    ANTI JOIN mart_copom_decision_eve USING (meeting)
    UNION ALL
    SELECT meeting, 'repeated_decision' AS failure_reason
    FROM mart_copom_decision_eve
    GROUP BY meeting
    HAVING count(*) > 1
    UNION ALL
    SELECT
        meeting,
        CASE
            WHEN survey_date IS NULL THEN 'no_survey'
            WHEN trade_date >= meeting_date THEN 'not_before_the_meeting'
            WHEN survey_date >= meeting_date THEN 'not_before_the_meeting'
            WHEN (di_rate IS NULL) = (di_missing IS NULL) THEN 'rate_and_reason_disagree'
            WHEN (chance IS NULL) = (chance_missing IS NULL) THEN 'chance_and_reason_disagree'
            WHEN chance NOT BETWEEN 0 AND 100 THEN 'price_is_not_a_chance'
        END AS failure_reason
    FROM mart_copom_decision_eve
    LEFT JOIN decided USING (meeting)
    UNION ALL
    SELECT meeting, 'rate_of_a_poor_fit' AS failure_reason
    FROM mart_copom_decision_eve AS eves
    JOIN copom_meeting_day AS days USING (trade_date, meeting)
    WHERE days.largest_fit_error > 3 AND eves.di_rate IS NOT NULL
)
SELECT *
FROM failures
WHERE failure_reason IS NOT NULL
