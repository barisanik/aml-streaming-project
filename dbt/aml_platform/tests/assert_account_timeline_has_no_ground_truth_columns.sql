-- mart_account_timeline is readable by app_grafana, so it must not expose ground truth.
-- Returns any column whose name points at answer key or scenario data, or one row if the
-- table is missing (so the check cannot pass on an empty column list).

WITH timeline_columns AS (
    SELECT column_name::text AS column_name
    FROM information_schema.columns
    WHERE table_schema = '{{ ref("mart_account_timeline").schema }}'
        AND table_name = '{{ ref("mart_account_timeline").identifier }}'
)

SELECT column_name
FROM timeline_columns
WHERE column_name ILIKE '%answer%'
    OR column_name ILIKE '%scenario%'
    OR column_name ILIKE '%inject%'
    OR column_name ILIKE '%ground_truth%'
    OR column_name ILIKE '%true_positive%'
    OR column_name ILIKE '%false_positive%'
    OR column_name IN ('is_tp', 'is_fp', 'tp', 'fp', 'label', 'is_fraud')

UNION ALL

SELECT 'table not found'
WHERE NOT EXISTS (SELECT 1 FROM timeline_columns)
