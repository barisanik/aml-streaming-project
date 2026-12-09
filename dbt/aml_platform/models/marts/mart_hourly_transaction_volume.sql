/*
    One row per synthetic hour (event_time, UTC), channel, transaction type and currency.

    Currency is part of the grain because amounts in TRY, GBP and EUR cannot be summed together.

    Incremental merge with bucket recompute: hours that received transactions since the last build
    (by inserted_at, with lookback) are aggregated again from the full staging table and merged.
    This also catches late rows whose event_time falls in an older hour.

    microbatch is not used. Its batches follow the wall clock, while the hour buckets follow the
    compressed synthetic event_time, so a run would look for new data on the wrong dates.
*/

{{
  config(
    materialized='incremental',
    unique_key=['event_hour', 'channel', 'txn_type', 'currency'],
    incremental_strategy='merge'
  )
}}

WITH transactions AS (
    SELECT
        *,
        date_trunc('hour', event_time, 'UTC') AS event_hour
    FROM {{ ref('stg_transactions') }}
),

{% if is_incremental() %}

-- COALESCE recomputes everything when the target table exists but is still empty.
changed_hours AS (
    SELECT DISTINCT event_hour
    FROM transactions
    WHERE inserted_at >= (
        SELECT COALESCE(MAX(last_inserted_at) - INTERVAL '{{ var("lookback_mins") }} minutes', '-infinity'::timestamptz)
        FROM {{ this }}
    )
),

{% endif %}

scoped AS (
    SELECT t.*
    FROM transactions AS t
    {% if is_incremental() %}
    INNER JOIN changed_hours AS c
        ON c.event_hour = t.event_hour
    {% endif %}
)

SELECT
    event_hour,
    channel,
    txn_type,
    currency,
    COUNT(*)                        AS txn_count,
    SUM(amount)                     AS total_amount,
    AVG(amount)                     AS avg_amount,
    MAX(amount)                     AS max_amount,
    COUNT(DISTINCT account_id)      AS distinct_accounts,
    MAX(inserted_at)                AS last_inserted_at,
    now()                           AS aggregated_at
FROM scoped
GROUP BY event_hour, channel, txn_type, currency
