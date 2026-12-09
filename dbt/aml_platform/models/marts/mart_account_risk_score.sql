/*
    One row per account with at least one alert in the last risk_lookback_days synthetic days.

    risk_score = sum over rules of min(unique triggers, risk_trigger_cap) x rule weight x severity weight.
    A trigger is one (transaction_id, rule_id) pair, so replay duplicates do not raise the score.
    When a rule has more triggers than the cap, the highest severity ones are counted.

    The window is anchored to the latest alert event_time, not now(), because event_time runs on the
    compressed synthetic clock. The table is rebuilt on every run since moving the anchor changes
    every account's window.
*/

{%- set rule_weights = var('risk_rule_weights') -%}
{%- set severity_weights = var('risk_severity_weights') -%}
{%- set bands = var('risk_band_thresholds') %}

WITH unique_triggers AS (
    SELECT DISTINCT ON (transaction_id, rule_id)
        account_id,
        transaction_id,
        rule_id,
        severity,
        event_time
    FROM {{ ref('stg_alerts') }}
    ORDER BY transaction_id, rule_id, alert_time, alert_id
),

anchor AS (
    SELECT MAX(event_time) AS scored_as_of_event_time
    FROM {{ ref('stg_alerts') }}
),

windowed AS (
    SELECT
        t.*,
        CASE t.rule_id
            {%- for rule_id, weight in rule_weights.items() %}
            WHEN '{{ rule_id }}' THEN {{ weight }}
            {%- endfor %}
            ELSE {{ var('risk_default_rule_weight') }}
        END                                             AS rule_weight,
        CASE t.severity
            {%- for severity, weight in severity_weights.items() %}
            WHEN '{{ severity }}' THEN {{ weight }}
            {%- endfor %}
        END                                             AS severity_weight
    FROM unique_triggers AS t
    CROSS JOIN anchor AS a
    WHERE t.event_time > a.scored_as_of_event_time - INTERVAL '{{ var("risk_lookback_days") }} days'
),

ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY account_id, rule_id
            ORDER BY severity_weight DESC, event_time DESC, transaction_id
        )                                               AS trigger_rank
    FROM windowed
),

per_rule AS (
    SELECT
        account_id,
        rule_id,
        COUNT(*)                                                                    AS triggers,
        COUNT(*) FILTER (WHERE trigger_rank <= {{ var('risk_trigger_cap') }})       AS counted_triggers,
        SUM(rule_weight * severity_weight)
            FILTER (WHERE trigger_rank <= {{ var('risk_trigger_cap') }})            AS points,
        MIN(event_time)                                                             AS first_trigger_event_time,
        MAX(event_time)                                                             AS last_trigger_event_time
    FROM ranked
    GROUP BY account_id, rule_id
),

per_account AS (
    SELECT
        account_id,
        SUM(points)                                     AS risk_score,
        SUM(triggers)                                   AS unique_triggers,
        COUNT(*)                                        AS distinct_rules,
        -- Explainability: how each rule contributed to the score
        jsonb_object_agg(
            rule_id,
            jsonb_build_object('triggers', triggers, 'counted_triggers', counted_triggers, 'points', points)
            ORDER BY rule_id
        )                                               AS rule_breakdown,
        MIN(first_trigger_event_time)                   AS first_trigger_event_time,
        MAX(last_trigger_event_time)                    AS last_trigger_event_time
    FROM per_rule
    GROUP BY account_id
)

SELECT
    p.account_id,
    p.risk_score,
    CASE
        WHEN p.risk_score >= {{ bands['high'] }} THEN 'high'
        WHEN p.risk_score >= {{ bands['medium'] }} THEN 'medium'
        ELSE 'low'
    END                                                 AS risk_band,
    p.unique_triggers,
    p.distinct_rules,
    p.rule_breakdown,
    p.first_trigger_event_time,
    p.last_trigger_event_time,
    a.scored_as_of_event_time,
    {{ var('risk_lookback_days') }}                     AS lookback_days,
    now()                                               AS scored_at
FROM per_account AS p
CROSS JOIN anchor AS a
