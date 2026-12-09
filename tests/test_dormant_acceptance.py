# tests/test_dormant_acceptance.py
"""
PO-owned acceptance tests for R-004 dormant activation.
Written from TODO/spec_R-004_dormant_activation.md only, independent of the implementation's own unit tests.
"""

import csv
import sys
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parent.parent
for sub in ("shared", "scripts/detector"):
    sys.path.insert(0, str(ROOT / sub))

from schemas import Channel, Transaction, TxnType  # noqa: E402
import rule_engine  # noqa: E402
from account_history import AccountHistory  # noqa: E402

CFG = yaml.safe_load((ROOT / "configs" / "scenario_config.yml").read_text(encoding="utf-8"))["scenario_types"]["dormant_activation"]
T0 = datetime(2026, 3, 1, 9, 0, tzinfo=timezone.utc)
DORMANT_DAYS = CFG["min_dormant_days"]


def txn(account, event_time, amount=3000, txn_type=TxnType.TRANSFER_OUT, tid=None):
    return Transaction(
        transaction_id=tid or str(uuid.uuid4()),
        account_id=account,
        counterparty_id="cp-1",
        amount=Decimal(str(amount)),
        currency="TRY",
        txn_type=txn_type,
        merchant_category=None,
        channel=Channel.MOBILE,
        city="Istanbul",
        country="TR",
        event_time=event_time,
        produced_at=event_time,
    )


def dormant_burst(account="acc-1", gap_days=DORMANT_DAYS + 5, n=3, amount=4000, step_min=15):
    """Backfill transaction, then n transfer_outs after the gap. Returns (history, burst)."""
    history = AccountHistory(CFG)
    history.record(txn(account, T0 - timedelta(days=gap_days), amount=50, txn_type=TxnType.CARD_PAYMENT))
    burst = [txn(account, T0 + timedelta(minutes=step_min * i), amount=amount) for i in range(n)]
    for t in burst:
        history.record(t)
    return history, burst


def test_config_declares_r004():
    assert CFG["rule_id"] == "R-004"
    assert CFG["name"] == "dormant_activation"
    assert CFG["severity"] in ("low", "medium", "high")
    # scenario amounts must stay out of the structuring band so R-001 does not fire on injected series
    structuring = rule_engine.scenario_types["structuring"]
    assert CFG["max_amount"] < structuring["threshold"] * structuring["band_low_pct"]
    assert CFG["max_amount"] * CFG["series_length"]["min"] >= CFG["min_total_amount"]
    assert CFG["series_length"]["min"] >= CFG["min_count"]


def test_burst_after_long_silence_triggers():
    history, burst = dormant_burst()
    triggered, txns = rule_engine.check_dormant_activation(history, "acc-1")
    assert triggered
    assert {t.transaction_id for t in txns} == {t.transaction_id for t in burst}


def test_gap_just_below_threshold_does_not_trigger():
    history, _ = dormant_burst(gap_days=DORMANT_DAYS - 1)
    triggered, _ = rule_engine.check_dormant_activation(history, "acc-1")
    assert not triggered


def test_gap_exactly_at_threshold_triggers():
    history, _ = dormant_burst(gap_days=DORMANT_DAYS)
    triggered, _ = rule_engine.check_dormant_activation(history, "acc-1")
    assert triggered


def test_too_few_transactions_does_not_trigger():
    history, _ = dormant_burst(n=CFG["min_count"] - 1, amount=CFG["max_amount"])
    triggered, _ = rule_engine.check_dormant_activation(history, "acc-1")
    assert not triggered


def test_total_below_minimum_does_not_trigger():
    amount = CFG["min_amount"]  # min_count * min_amount < min_total_amount with shipped config
    if amount * CFG["min_count"] >= CFG["min_total_amount"]:
        pytest.skip("config makes this case unreachable")
    history, _ = dormant_burst(n=CFG["min_count"], amount=amount)
    triggered, _ = rule_engine.check_dormant_activation(history, "acc-1")
    assert not triggered


def test_non_transfer_out_and_out_of_range_amounts_do_not_count():
    history = AccountHistory(CFG)
    history.record(txn("acc-1", T0 - timedelta(days=DORMANT_DAYS + 5), amount=50, txn_type=TxnType.CARD_PAYMENT))
    for i in range(6):
        history.record(txn("acc-1", T0 + timedelta(minutes=i), amount=CFG["max_amount"], txn_type=TxnType.TRANSFER_IN))
    for i in range(6):
        history.record(txn("acc-1", T0 + timedelta(minutes=10 + i), amount=CFG["max_amount"] + 1))
    triggered, txns = rule_engine.check_dormant_activation(history, "acc-1")
    assert not triggered and txns == []


def test_active_account_without_gap_never_triggers():
    history = AccountHistory(CFG)
    for i in range(10):
        history.record(txn("acc-1", T0 + timedelta(days=i), amount=CFG["max_amount"]))
    triggered, _ = rule_engine.check_dormant_activation(history, "acc-1")
    assert not triggered


def test_first_ever_transactions_have_no_history_so_no_alert():
    history = AccountHistory(CFG)
    for i in range(5):
        history.record(txn("acc-1", T0 + timedelta(minutes=i), amount=CFG["max_amount"]))
    triggered, _ = rule_engine.check_dormant_activation(history, "acc-1")
    assert not triggered


def test_replayed_transactions_do_not_double_count():
    history = AccountHistory(CFG)
    history.record(txn("acc-1", T0 - timedelta(days=DORMANT_DAYS + 5), amount=50, txn_type=TxnType.CARD_PAYMENT))
    burst = [txn("acc-1", T0 + timedelta(minutes=15 * i), amount=CFG["min_amount"]) for i in range(2)]
    for t in burst + burst + burst:
        history.record(t)
    triggered, txns = rule_engine.check_dormant_activation(history, "acc-1")
    assert len(txns) == 2 and not triggered  # replay must not inflate the count past min_count


def test_late_arriving_old_transaction_does_not_move_last_activity_back():
    history = AccountHistory(CFG)
    history.record(txn("acc-1", T0, amount=100, txn_type=TxnType.CARD_PAYMENT))
    history.record(txn("acc-1", T0 - timedelta(days=DORMANT_DAYS + 10), amount=100, txn_type=TxnType.CARD_PAYMENT))
    # next transaction is only minutes after the real last activity: no dormancy
    history.record(txn("acc-1", T0 + timedelta(minutes=5), amount=CFG["max_amount"]))
    assert history.reactivation("acc-1") is None


def test_accounts_are_isolated():
    history, _ = dormant_burst("acc-1")
    triggered_other, _ = rule_engine.check_dormant_activation(history, "acc-2")
    assert not triggered_other


def test_reactivation_window_expires():
    history = AccountHistory(CFG)
    history.record(txn("acc-1", T0 - timedelta(days=DORMANT_DAYS + 5), amount=50, txn_type=TxnType.CARD_PAYMENT))
    history.record(txn("acc-1", T0, amount=CFG["max_amount"]))
    late = T0 + timedelta(hours=CFG["window_hours"] + 1)
    history.record(txn("acc-1", late, amount=CFG["max_amount"]))
    history.record(txn("acc-1", late + timedelta(minutes=5), amount=CFG["max_amount"]))
    triggered, _ = rule_engine.check_dormant_activation(history, "acc-1")
    assert not triggered


def test_qualifies_dormant_activation_boundaries():
    q = rule_engine.qualifies_dormant_activation
    assert q(txn("a", T0, amount=CFG["min_amount"]))
    assert q(txn("a", T0, amount=CFG["max_amount"]))
    assert not q(txn("a", T0, amount=CFG["min_amount"] - 1))
    assert not q(txn("a", T0, amount=CFG["max_amount"] + 1))
    assert not q(txn("a", T0, amount=CFG["min_amount"], txn_type=TxnType.TRANSFER_IN))


def test_summary_is_json_serializable_and_explains_trigger():
    import json

    history, burst = dormant_burst(gap_days=DORMANT_DAYS + 7)
    _, txns = rule_engine.check_dormant_activation(history, "acc-1")
    summary = rule_engine.summarize_dormant_activation(history, "acc-1", txns)
    json.dumps(summary)
    assert summary["qualifying_transaction_count"] == len(txns)
    assert Decimal(summary["total_amount"]) == sum(t.amount for t in txns)
    assert summary["dormant_days"] >= DORMANT_DAYS
    for key in ("previous_activity_time", "reactivation_start", "window_start", "window_end", "thresholds"):
        assert key in summary
    assert summary["thresholds"]["min_dormant_days"] == DORMANT_DAYS


def test_scenario_rule_map_and_matrix_list_r004():
    rows = list(csv.DictReader((ROOT / "dbt/aml_platform/seeds/scenario_rule_map.csv").open(encoding="utf-8")))
    row = next(r for r in rows if r["scenario_type"] == "dormant_activation")
    assert row["expected_rule_id"] == "R-004" and row["is_implemented"] == "true"
    matrix = (ROOT / "docs" / "scenario_rule_matrix.md").read_text(encoding="utf-8")
    line = next(l for l in matrix.splitlines() if l.startswith("| dormant_activation"))
    assert "R-004" in line and "Implemented" in line and "Not implemented" not in line
    ato = next(l for l in matrix.splitlines() if l.startswith("| account_takeover"))
    assert "Not implemented" in ato


def test_detector_has_no_ground_truth_dependency():
    for name in ("account_history.py", "rule_engine.py"):
        text = (ROOT / "scripts" / "detector" / name).read_text(encoding="utf-8").lower()
        for banned in ("answer_key", "profiles.json", "scenario_id"):
            assert banned not in text, f"{name} must not reference {banned}"
