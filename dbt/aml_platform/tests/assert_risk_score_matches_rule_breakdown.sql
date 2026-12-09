-- risk_score must equal the sum of the points in rule_breakdown, and no rule may count
-- more triggers than risk_trigger_cap.

SELECT
    r.account_id,
    r.risk_score,
    SUM((b.value ->> 'points')::numeric)            AS breakdown_points,
    MAX((b.value ->> 'counted_triggers')::int)      AS max_counted_triggers
FROM {{ ref('mart_account_risk_score') }} AS r
CROSS JOIN LATERAL jsonb_each(r.rule_breakdown) AS b
GROUP BY r.account_id, r.risk_score
HAVING r.risk_score <> SUM((b.value ->> 'points')::numeric)
    OR MAX((b.value ->> 'counted_triggers')::int) > {{ var('risk_trigger_cap') }}
