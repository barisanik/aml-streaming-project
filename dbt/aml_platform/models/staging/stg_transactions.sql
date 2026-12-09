{{
  config(
    materialized='incremental',
    unique_key='transaction_id',
    incremental_strategy='merge'
  )
}}

SELECT
    transaction_id,
    account_id,
    counterparty_id,
    amount,
    currency,
    txn_type,
    merchant_category,
    channel,
    city,
    country,
    event_time,
    produced_at,
    device_id,
    inserted_at
FROM {{ source('raw', 'transactions') }}

{% if is_incremental() %}

-- COALESCE loads everything when the target table exists but is still empty.
-- event_time is simulated and can be backdated (e.g. dormant backfills).
-- inserted_at tracks raw writes so late or backdated rows are picked up.
WHERE inserted_at >= (
    SELECT COALESCE(MAX(inserted_at) - INTERVAL '{{ var("lookback_mins") }} minutes', '-infinity'::timestamptz)
    FROM {{ this }}
)

{% endif %}
