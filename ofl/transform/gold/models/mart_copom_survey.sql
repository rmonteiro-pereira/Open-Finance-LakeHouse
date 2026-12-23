-- What the Focus survey expected of the Selic after each Copom meeting, since 2025-11-17.
-- Grain: `survey_date` x `meeting`, named as in the survey (`R1/2027`). Rates are in percent a year.
--
-- A survey was public only from `published_date`: a view of a day may use the last one published up to that day.
-- `meeting_date` is null when no calendar had announced the meeting by then. `minimum` and `maximum` are single answers, not an interval.
-- Open: the survey is the central bank's.
SELECT
    survey.date AS survey_date,
    survey.published_date,
    survey.meeting,
    CASE
        WHEN year(listed.meeting_date) <= year(survey.published_date) OR listed.calendar_published <= survey.published_date
        THEN listed.meeting_date
    END AS meeting_date,
    survey.median,
    survey.minimum,
    survey.maximum,
    survey.respondents
FROM fact_copom_expectation AS survey
LEFT JOIN dim_copom_meeting AS listed ON listed.meeting = survey.meeting
ORDER BY survey_date, right(survey.meeting, 4), survey.meeting
