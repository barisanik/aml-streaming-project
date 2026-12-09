-- The incremental day buckets must hold exactly the rows of stg_alerts.
-- Returns one row per day and rule where the counts differ.

WITH expected AS (
    SELECT
        (event_time AT TIME ZONE 'UTC')::date   AS alert_date,
        rule_id,
        COUNT(*)                                AS alert_rows,
        COUNT(DISTINCT transaction_id)          AS unique_triggers
    FROM {{ ref('stg_alerts') }}
    GROUP BY 1, 2
)

SELECT
    COALESCE(e.alert_date, m.alert_date)    AS alert_date,
    COALESCE(e.rule_id, m.rule_id)          AS rule_id,
    e.alert_rows                            AS expected_alert_rows,
    m.alert_rows                            AS actual_alert_rows,
    e.unique_triggers                       AS expected_unique_triggers,
    m.unique_triggers                       AS actual_unique_triggers
FROM expected AS e
FULL OUTER JOIN {{ ref('mart_daily_alert_summary') }} AS m
    ON m.alert_date = e.alert_date
    AND m.rule_id = e.rule_id
WHERE e.alert_rows IS DISTINCT FROM m.alert_rows
    OR e.unique_triggers IS DISTINCT FROM m.unique_triggers
