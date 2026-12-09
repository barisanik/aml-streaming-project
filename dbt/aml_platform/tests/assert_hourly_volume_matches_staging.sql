-- The incremental hour buckets must hold exactly the rows of stg_transactions.
-- Returns one row per hour where the count or amount differs.

WITH expected AS (
    SELECT
        date_trunc('hour', event_time, 'UTC')   AS event_hour,
        COUNT(*)                                AS txn_count,
        SUM(amount)                             AS total_amount
    FROM {{ ref('stg_transactions') }}
    GROUP BY 1
),

actual AS (
    SELECT
        event_hour,
        SUM(txn_count)                          AS txn_count,
        SUM(total_amount)                       AS total_amount
    FROM {{ ref('mart_hourly_transaction_volume') }}
    GROUP BY 1
)

SELECT
    COALESCE(e.event_hour, a.event_hour)    AS event_hour,
    e.txn_count                             AS expected_txn_count,
    a.txn_count                             AS actual_txn_count,
    e.total_amount                          AS expected_total_amount,
    a.total_amount                          AS actual_total_amount
FROM expected AS e
FULL OUTER JOIN actual AS a
    ON a.event_hour = e.event_hour
WHERE e.txn_count IS DISTINCT FROM a.txn_count
    OR e.total_amount IS DISTINCT FROM a.total_amount
