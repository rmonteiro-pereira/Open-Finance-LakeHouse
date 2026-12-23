-- The decisions must account for every rate and every change of rate the Selic target series shows.
--
-- Two mistakes would make `in_force_since` name the wrong meeting without any sign of it:
--   1. a hole in the daily series drops a decision, or hides that it changed the rate;
--   2. a meeting missing from sources/copom_meetings.yml changed the rate, so the rate before the next
--      listed meeting is not the one the previous listed meeting decided.
WITH covered AS (
    SELECT min(date) AS first_day, max(date) AS last_day
    FROM fact_observation
    WHERE series_id = 'selic_meta'
),
meetings AS (
    SELECT
        listed.meeting_date,
        listed.effective_date,
        decisions.selic_target,
        decisions.previous_target,
        lag(decisions.selic_target) OVER (ORDER BY listed.meeting_date) AS last_decided_target
    FROM dim_copom_meeting listed
    CROSS JOIN covered
    LEFT JOIN mart_copom_decisions decisions USING (meeting_date)
    WHERE listed.meeting_date >= covered.first_day
      AND listed.effective_date <= covered.last_day
)
SELECT
    *,
    CASE
        WHEN selic_target IS NULL OR previous_target IS NULL THEN 'hole_in_the_target_series'
        ELSE 'rate_changed_outside_the_listed_meetings'
    END AS failure_reason
FROM meetings
WHERE selic_target IS NULL
   OR previous_target IS NULL
   OR previous_target <> last_decided_target
