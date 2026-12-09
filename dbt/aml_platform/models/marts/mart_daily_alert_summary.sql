/*
    One row per synthetic day (event_time, UTC) and rule.

    Incremental merge with bucket recompute: days that received alert rows since the last build
    (by inserted_at, with lookback) are aggregated again from the full staging table and merged.
    Partial sums are never added together, so distinct counts and percentiles stay exact.

    microbatch is not used. Its batches follow the wall clock, while the day buckets follow the
    compressed synthetic event_time, so a run would look for new data on the wrong dates.
*/

{{
  config(
    materialized='incremental',
    unique_key=['alert_date', 'rule_id'],
    incremental_strategy='merge'
  )
}}

WITH alerts AS (
    SELECT
        *,
        (event_time AT TIME ZONE 'UTC')::date AS alert_date
    FROM {{ ref('stg_alerts') }}
),

{% if is_incremental() %}

-- COALESCE recomputes everything when the target table exists but is still empty.
changed_days AS (
    SELECT DISTINCT alert_date
    FROM alerts
    WHERE inserted_at >= (
        SELECT COALESCE(MAX(last_inserted_at) - INTERVAL '{{ var("lookback_mins") }} minutes', '-infinity'::timestamptz)
        FROM {{ this }}
    )
),

{% endif %}

scoped AS (
    SELECT a.*
    FROM alerts AS a
    {% if is_incremental() %}
    INNER JOIN changed_days AS c
        ON c.alert_date = a.alert_date
    {% endif %}
)

SELECT
    alert_date,
    rule_id,
    MAX(rule_name)                                                          AS rule_name,
    COUNT(*)                                                                AS alert_rows,
    COUNT(DISTINCT transaction_id)                                          AS unique_triggers,
    COUNT(DISTINCT account_id)                                              AS distinct_accounts,
    COUNT(*) FILTER (WHERE severity = 'low')                                AS low_severity_alerts,
    COUNT(*) FILTER (WHERE severity = 'medium')                             AS medium_severity_alerts,
    COUNT(*) FILTER (WHERE severity = 'high')                               AS high_severity_alerts,
    AVG(detection_latency_ms)                                               AS avg_detection_latency_ms,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY detection_latency_ms)       AS p50_detection_latency_ms,
    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY detection_latency_ms)      AS p95_detection_latency_ms,
    MIN(event_time)                                                         AS first_alert_event_time,
    MAX(event_time)                                                         AS last_alert_event_time,
    MAX(inserted_at)                                                        AS last_inserted_at,
    now()                                                                   AS aggregated_at
FROM scoped
GROUP BY alert_date, rule_id
