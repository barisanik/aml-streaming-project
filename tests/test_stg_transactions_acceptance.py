# tests/test_stg_transactions_acceptance.py
"""PO-owned acceptance test: stg_transactions must not drop late or backdated rows (e.g. R-004 backfill)."""

import re
from pathlib import Path

SQL = (Path(__file__).resolve().parent.parent / "dbt" / "aml_platform" / "models" / "staging" / "stg_transactions.sql").read_text(encoding="utf-8")


def incremental_block():
    match = re.search(r"\{%\s*if is_incremental\(\)\s*%\}(.*?)\{%\s*endif\s*%\}", SQL, re.S)
    assert match, "is_incremental block missing"
    # drop SQL comments so wording in comments cannot satisfy or break the checks
    return re.sub(r"--[^\n]*", "", match.group(1))


def test_watermark_uses_inserted_at_not_event_time():
    block = incremental_block()
    assert "inserted_at" in block
    assert "event_time" not in block


def test_lookback_and_empty_target_fallback_kept():
    block = incremental_block()
    assert 'var("lookback_mins")' in block or "var('lookback_mins')" in block
    assert "-infinity" in block
    assert "{{ this }}" in block


def test_merge_strategy_and_unique_key_kept():
    assert "unique_key='transaction_id'" in SQL
    assert "incremental_strategy='merge'" in SQL


def test_selected_columns_unchanged():
    for column in ("transaction_id", "account_id", "counterparty_id", "amount", "currency", "txn_type", "merchant_category",
                   "channel", "city", "country", "event_time", "produced_at", "device_id", "inserted_at"):
        assert re.search(rf"^\s*{column},?\s*$", SQL, re.M), column
