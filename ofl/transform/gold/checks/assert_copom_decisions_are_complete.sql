-- Every listed meeting the Selic target series already covers must have its decision and the rate before it.
--
-- A hole in the daily series would drop the decision or hide that it changed the rate, and `in_force_since`
-- would then name an older meeting without any sign of the mistake.
WITH covered AS (
    SELECT min(date) AS first_day, max(date) AS last_day
    FROM fact_observation
    WHERE series_id = 'selic_meta'
)
SELECT
    meetings.meeting_date,
    meetings.effective_date,
    decisions.selic_target,
    decisions.previous_target
FROM dim_copom_meeting meetings
CROSS JOIN covered
LEFT JOIN mart_copom_decisions decisions USING (meeting_date)
WHERE meetings.meeting_date >= covered.first_day
  AND meetings.effective_date <= covered.last_day
  AND (decisions.selic_target IS NULL OR decisions.previous_target IS NULL)
