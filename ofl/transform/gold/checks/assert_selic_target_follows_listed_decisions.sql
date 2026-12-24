-- On every trade date the Selic target must be the one set by the last listed decision in force.
--
-- Another value means that the Copom changed the target outside the meetings of sources/copom_meetings.yml. The DI
-- estimate would then start from an old rate without any sign of it.
--
-- When the day after a meeting is a holiday, the series already shows the new target on it, one day before the decision is
-- in force. Those days are left out. A trade date the series has not reached yet has nothing to compare.
WITH trade_dates AS (
    SELECT DISTINCT date AS trade_date
    FROM fact_derivatives_quote
    WHERE date >= DATE '2025-12-19'
      AND (symbol LIKE 'DI1%' OR symbol LIKE 'CPM%')
),
in_force AS (
    SELECT
        trade_dates.trade_date,
        max(meetings.effective_date) AS effective_date
    FROM trade_dates
    JOIN dim_copom_meeting AS meetings ON meetings.effective_date <= trade_dates.trade_date
    GROUP BY trade_dates.trade_date
)
SELECT
    in_force.trade_date,
    in_force.effective_date,
    today.value AS target,
    decided.value AS decided_target
FROM in_force
JOIN fact_observation AS today ON today.series_id = 'selic_meta' AND today.date = in_force.trade_date
JOIN fact_observation AS decided ON decided.series_id = 'selic_meta' AND decided.date = in_force.effective_date
WHERE today.value <> decided.value
  AND NOT EXISTS (
      SELECT *
      FROM dim_copom_meeting AS announced
      WHERE announced.meeting_date < in_force.trade_date
        AND announced.effective_date > in_force.trade_date
  )
