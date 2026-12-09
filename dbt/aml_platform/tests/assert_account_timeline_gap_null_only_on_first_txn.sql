-- days_since_previous_txn is NULL exactly on each account's first transaction, and that first
-- transaction is the account's earliest event_time. Returns the rows that break this.

WITH first_event AS (
    SELECT account_id, MIN(event_time) AS first_event_time
    FROM {{ ref('stg_transactions') }}
    GROUP BY account_id
)

SELECT
    t.account_id,
    t.transaction_id,
    t.account_txn_seq,
    t.event_time,
    f.first_event_time,
    t.days_since_previous_txn
FROM {{ ref('mart_account_timeline') }} AS t
JOIN first_event AS f
    ON f.account_id = t.account_id
WHERE (t.days_since_previous_txn IS NULL) <> (t.account_txn_seq = 1)
    OR (t.account_txn_seq = 1 AND t.event_time <> f.first_event_time)
