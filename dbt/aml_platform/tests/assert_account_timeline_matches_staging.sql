-- The timeline must hold every stg_transactions row once and every stg_alerts row in alert_count.
-- Returns one row per check that fails.

WITH checks AS (
    SELECT
        'transaction_rows'                                          AS check_name,
        (SELECT COUNT(*) FROM {{ ref('stg_transactions') }})        AS expected,
        (SELECT COUNT(*) FROM {{ ref('mart_account_timeline') }})   AS actual

    UNION ALL

    SELECT
        'alert_rows',
        (SELECT COUNT(*) FROM {{ ref('stg_alerts') }}),
        (SELECT COALESCE(SUM(alert_count), 0) FROM {{ ref('mart_account_timeline') }})

    UNION ALL

    SELECT
        'alert_transactions',
        (SELECT COUNT(DISTINCT transaction_id) FROM {{ ref('stg_alerts') }}),
        (SELECT COUNT(*) FROM {{ ref('mart_account_timeline') }} WHERE is_alert_transaction)
)

SELECT *
FROM checks
WHERE expected IS DISTINCT FROM actual
