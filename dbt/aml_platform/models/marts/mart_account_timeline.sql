/*
    One row per transaction, ordered per account on the synthetic clock, with the alerts it raised.

    A rule raises alerts only on the incoming transaction, so every stg_alerts row joins to exactly one
    transaction through transaction_id and the grain stays one row per transaction.

    Two clocks, never mixed:
      event_time        simulated transaction time, used for ordering and the gaps between transactions
      first_alert_time  real wall-clock time the first alert on this transaction was raised

    Device columns: atm and branch transactions carry no device_id. They never count as a device change,
    and they are skipped when looking up the previous device, so mobile -> atm -> mobile with the same
    device is not a change. Postgres has no IGNORE NULLS, so the previous non-null device is the running
    max of a sortable "event_time | transaction_id | device_id" key over the preceding rows. The key
    order matches the window order, so the max is the latest preceding device, and it is computed in the
    same sort as the other window functions.

    Built only from stg_transactions and stg_alerts: no answer key or scenario data.
    Rebuilt in full on every run because each row depends on the account's whole history.
*/

WITH ranked_alerts AS (
    SELECT
        transaction_id,
        rule_id,
        rule_name,
        severity,
        alert_time,
        ROW_NUMBER() OVER (
            PARTITION BY transaction_id, rule_id
            ORDER BY alert_time, rule_name
        ) AS rule_occurrence
    FROM {{ ref('stg_alerts') }}
),

alerts_per_transaction AS (
    SELECT
        transaction_id,
        COUNT(*)                                                    AS alert_count,
        -- Keep one ID/name pair per rule even when replays add alert rows.
        STRING_AGG(rule_id, ',' ORDER BY rule_id)
            FILTER (WHERE rule_occurrence = 1)                      AS alert_rule_ids,
        STRING_AGG(rule_name, ',' ORDER BY rule_id)
            FILTER (WHERE rule_occurrence = 1)                      AS alert_rule_names,
        MAX(
            CASE severity
                WHEN 'low' THEN 1
                WHEN 'medium' THEN 2
                WHEN 'high' THEN 3
            END
        )                                                           AS max_severity_rank,
        MIN(alert_time)                                             AS first_alert_time
    FROM ranked_alerts
    GROUP BY transaction_id
),

transactions AS (
    SELECT
        account_id,
        transaction_id,
        event_time,
        txn_type,
        channel,
        amount,
        currency,
        device_id,
        city,
        country,
        -- Fixed width sort key: 20 chars of UTC time, 36 chars of uuid, then the device
        CASE WHEN device_id IS NOT NULL THEN
            TO_CHAR(event_time AT TIME ZONE 'UTC', 'YYYYMMDDHH24MISSUS')
                || transaction_id::text
                || device_id
        END COLLATE "C"                                             AS device_sort_key
    FROM {{ ref('stg_transactions') }}
),

sequenced AS (
    SELECT
        account_id,
        transaction_id,
        event_time,
        txn_type,
        channel,
        amount,
        currency,
        device_id,
        city,
        country,
        ROW_NUMBER() OVER account_order                             AS account_txn_seq,
        LAG(event_time) OVER account_order                          AS previous_event_time,
        LAG(city) OVER account_order                                AS previous_city,
        LAG(country) OVER account_order                             AS previous_country,
        SUBSTRING(
            MAX(device_sort_key) OVER (
                account_order ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
            )
            FROM 57
        )                                                           AS previous_device_id,
        ROW_NUMBER() OVER (
            PARTITION BY account_id, device_id
            ORDER BY event_time, transaction_id
        )                                                           AS device_occurrence,
        ROW_NUMBER() OVER (
            PARTITION BY account_id, country
            ORDER BY event_time, transaction_id
        )                                                           AS country_occurrence
    FROM transactions
    WINDOW account_order AS (PARTITION BY account_id ORDER BY event_time, transaction_id)
)

SELECT
    s.account_id,
    s.transaction_id,
    s.event_time,
    s.account_txn_seq,
    s.txn_type,
    s.channel,
    s.amount,
    s.currency,
    s.device_id,
    s.city,
    s.country,
    s.previous_event_time,
    ROUND(EXTRACT(EPOCH FROM s.event_time - s.previous_event_time) / 86400, 6)
                                                                    AS days_since_previous_txn,
    s.previous_device_id,
    COALESCE(s.device_id <> s.previous_device_id, FALSE)            AS device_changed,
    (s.device_id IS NOT NULL AND s.previous_device_id IS NOT NULL AND s.device_occurrence = 1)
                                                                    AS is_new_device,
    COALESCE(s.city <> s.previous_city, FALSE)                      AS city_changed,
    COALESCE(s.country <> s.previous_country, FALSE)                AS country_changed,
    (s.account_txn_seq > 1 AND s.country_occurrence = 1)            AS is_new_country,
    COALESCE(a.alert_count, 0)                                      AS alert_count,
    a.alert_rule_ids,
    a.alert_rule_names,
    CASE a.max_severity_rank
        WHEN 1 THEN 'low'
        WHEN 2 THEN 'medium'
        WHEN 3 THEN 'high'
    END                                                             AS alert_max_severity,
    a.first_alert_time,
    a.transaction_id IS NOT NULL                                    AS is_alert_transaction
FROM sequenced AS s
LEFT JOIN alerts_per_transaction AS a
    ON a.transaction_id = s.transaction_id
