-- One row per Copom meeting already decided: the Selic target and the day it came into force.
-- Grain: `meeting_date`. Only meetings listed in sources/copom_meetings.yml are here.
--
-- The target is the central bank's daily series (SGS 432) on the first day in force. On the meeting day the
-- series still has the old rate, because the decision is announced that evening.
-- `in_force_since` is the start of the current level: meetings that kept the rate do not move it. It is null
-- while no listed meeting has changed the rate yet, because the level then began before the list.
WITH target AS (
    SELECT date, value
    FROM fact_observation
    WHERE series_id = 'selic_meta'
),
decisions AS (
    SELECT
        meetings.meeting,
        meetings.meeting_date,
        meetings.effective_date,
        decided.value AS selic_target,
        before.value AS previous_target
    FROM dim_copom_meeting meetings
    JOIN target decided ON decided.date = meetings.effective_date
    LEFT JOIN target before ON before.date = meetings.meeting_date
)
SELECT
    meeting,
    meeting_date,
    effective_date,
    selic_target,
    previous_target,
    max(CASE WHEN selic_target <> previous_target THEN effective_date END)
        OVER (ORDER BY meeting_date) AS in_force_since
FROM decisions
ORDER BY meeting_date
