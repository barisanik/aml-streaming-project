"""Check the staging transaction watermark and merge settings from SQL text."""

from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
STG_TRANSACTIONS_PATH = (
    PROJECT_ROOT / "dbt" / "aml_platform" / "models" / "staging" / "stg_transactions.sql"
)


def test_stg_transactions_uses_inserted_at_watermark_and_merge():
    sql = STG_TRANSACTIONS_PATH.read_text(encoding="utf-8")
    assert "materialized='incremental'" in sql
    assert "unique_key='transaction_id'" in sql
    assert "incremental_strategy='merge'" in sql

    incremental_block = sql.split("{% if is_incremental() %}", 1)[1].split("{% endif %}", 1)[0]
    where_clause = incremental_block.split("WHERE ", 1)[1]
    assert where_clause.startswith("inserted_at >=")
    assert "event_time" not in where_clause.lower()
    assert "COALESCE(MAX(inserted_at) - INTERVAL" in where_clause
    assert "{{ var(\"lookback_mins\") }} minutes" in where_clause
    assert "'-infinity'::timestamptz" in where_clause
    assert "FROM {{ this }}" in where_clause
