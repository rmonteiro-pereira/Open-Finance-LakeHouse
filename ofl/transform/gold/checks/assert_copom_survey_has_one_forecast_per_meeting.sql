-- Each survey must have one forecast per meeting, inside its own range, and must be published after the day it was taken.
SELECT survey_date, meeting, 'repeated_forecast' AS failure_reason
FROM mart_copom_survey
GROUP BY survey_date, meeting
HAVING count(*) > 1
UNION ALL
SELECT
    survey_date,
    meeting,
    CASE
        WHEN published_date <= survey_date THEN 'published_before_it_was_taken'
        ELSE 'median_outside_the_range'
    END AS failure_reason
FROM mart_copom_survey
WHERE published_date <= survey_date
   OR median NOT BETWEEN minimum AND maximum
