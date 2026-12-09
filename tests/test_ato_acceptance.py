# tests/test_ato_acceptance.py
"""
PO-owned acceptance tests for R-005 account takeover.
Written from TODO/spec_R-005_account_takeover.md only, independent of the implementation's own unit tests.
"""

import csv
import json
import logging
import random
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
from account_baseline import AccountBaseline  # noqa: E402

SCN = yaml.safe_load((ROOT / "configs" / "scenario_config.yml").read_text(encoding="utf-8"))["scenario_types"]
CFG = SCN["account_takeover"]
N = CFG["learning_txn_count"]
T0 = datetime(2026, 3, 1, 9, 0, tzinfo=timezone.utc)
BASE_AMOUNT = 400                                   # baseline mean 400 -> spike threshold 2000 (above the 1500 floor)
THRESHOLD = max(Decimal(str(CFG["min_amount"])), Decimal(str(CFG["spike_multiplier"])) * BASE_AMOUNT)
HOME_DEVICE, ATTACK_DEVICE = "DEV-home", "DEV-attacker"


def txn(account, event_time, amount=BASE_AMOUNT, txn_type=TxnType.TRANSFER_OUT, device=HOME_DEVICE,
        country="TR", channel=Channel.MOBILE, tid=None):
    return Transaction(
        transaction_id=tid or str(uuid.uuid4()),
        account_id=account,
        counterparty_id="cp-1",
        amount=Decimal(str(amount)),
        currency="TRY",
        txn_type=txn_type,
        merchant_category=None,
        channel=channel,
        city="Istanbul",
        country=country,
        event_time=event_time,
        produced_at=event_time,
        device_id=device,
    )


def learned(account="acc-1"):
    """Baseline with N home transactions (mean = BASE_AMOUNT), then returned for further records."""
    baseline = AccountBaseline(CFG)
    for i in range(N):
        baseline.record(txn(account, T0 - timedelta(days=2) + timedelta(hours=i)))
    return baseline


def attack(baseline, account="acc-1", n=2, amount=THRESHOLD, start=T0, step_min=10, device=ATTACK_DEVICE, country="US"):
    burst = [txn(account, start + timedelta(minutes=step_min * i), amount=amount, device=device, country=country) for i in range(n)]
    for t in burst:
        baseline.record(t)
    return burst


def test_config_declares_r005():
    assert CFG["rule_id"] == "R-005" and CFG["name"] == "account_takeover"
    assert CFG["severity"] in ("low", "medium", "high")
    assert CFG["forced_txn_type"] == "transfer_out"
    assert CFG["series_length"]["min"] >= CFG["min_count"]
    assert CFG["amount_multiplier"]["min"] > CFG["spike_multiplier"]
    assert CFG["min_amount"] <= CFG["max_amount"]


def test_producer_config_has_behavior_block_with_foreign_countries():
    behavior = yaml.safe_load((ROOT / "configs" / "producer_config.yml").read_text(encoding="utf-8"))["account_behavior"]
    assert 0 < behavior["new_device_probability"] < 0.1 and 0 < behavior["travel_probability"] < 0.1
    home = {l["country"] for l in yaml.safe_load((ROOT / "configs" / "profile_config.yml").read_text(encoding="utf-8"))["locations"]}
    foreign = {l["country"] for l in behavior["foreign_locations"]}
    assert len(foreign) >= 3 and not (foreign & home)


def test_takeover_burst_triggers_and_counts_both_transactions():
    baseline = learned()
    burst = attack(baseline)
    triggered, txns = rule_engine.check_account_takeover(baseline, "acc-1")
    assert triggered
    assert {t.transaction_id for t in txns} == {t.transaction_id for t in burst}


def test_nothing_opens_during_learning_period():
    baseline = AccountBaseline(CFG)
    for i in range(N):  # new device and new country on every learning transaction is still just learning
        baseline.record(txn("acc-1", T0 + timedelta(minutes=i), amount=5000, device=f"DEV-{i}", country=["TR", "US", "JP", "BR", "AE"][i % 5]))
    assert baseline.session("acc-1") is None
    assert rule_engine.check_account_takeover(baseline, "acc-1") == (False, [])


def test_single_signal_new_device_only_does_not_trigger():
    baseline = learned()
    attack(baseline, country="TR")
    assert rule_engine.check_account_takeover(baseline, "acc-1") == (False, [])


def test_single_signal_new_country_only_does_not_trigger():
    baseline = learned()
    attack(baseline, device=HOME_DEVICE, country="US")
    assert rule_engine.check_account_takeover(baseline, "acc-1") == (False, [])


def test_single_signals_do_not_combine_across_transactions():
    baseline = learned()
    baseline.record(txn("acc-1", T0, device="DEV-new-phone", country="TR"))          # legit new phone
    baseline.record(txn("acc-1", T0 + timedelta(hours=1), device="DEV-new-phone", country="US"))  # later trip, phone already known
    attack(baseline, n=2, device="DEV-new-phone", country="US", start=T0 + timedelta(hours=2))
    assert rule_engine.check_account_takeover(baseline, "acc-1") == (False, [])


def test_below_min_count_does_not_trigger():
    baseline = learned()
    attack(baseline, n=CFG["min_count"] - 1)
    assert not rule_engine.check_account_takeover(baseline, "acc-1")[0]


def test_amount_boundary_is_inclusive_and_just_below_is_excluded():
    at = learned("a")
    attack(at, "a", amount=THRESHOLD)
    assert rule_engine.check_account_takeover(at, "a")[0]
    below = learned("b")
    attack(below, "b", amount=THRESHOLD - Decimal("0.01"))
    assert rule_engine.check_account_takeover(below, "b") == (False, [])


def test_min_amount_floor_applies_even_when_spike_multiple_is_lower():
    baseline = AccountBaseline(CFG)
    for i in range(N):
        baseline.record(txn("acc-1", T0 - timedelta(days=1) + timedelta(hours=i), amount=10))   # 5x mean = 50, floor is higher
    attack(baseline, amount=CFG["min_amount"] - 1)
    assert rule_engine.check_account_takeover(baseline, "acc-1") == (False, [])
    other = AccountBaseline(CFG)
    for i in range(N):
        other.record(txn("acc-2", T0 - timedelta(days=1) + timedelta(hours=i), amount=10))
    attack(other, "acc-2", amount=CFG["min_amount"])
    assert rule_engine.check_account_takeover(other, "acc-2")[0]


def test_wrong_type_and_other_device_transactions_do_not_count():
    baseline = learned()
    first = attack(baseline, n=1)[0]
    baseline.record(txn("acc-1", T0 + timedelta(minutes=5), amount=THRESHOLD, txn_type=TxnType.CASH_WITHDRAWAL, device=ATTACK_DEVICE, country="US"))
    baseline.record(txn("acc-1", T0 + timedelta(minutes=6), amount=THRESHOLD, device=HOME_DEVICE, country="TR"))
    triggered, txns = rule_engine.check_account_takeover(baseline, "acc-1")
    assert not triggered and [t.transaction_id for t in txns] == [first.transaction_id]


def test_atm_without_device_is_not_a_new_device():
    baseline = learned()
    baseline.record(txn("acc-1", T0, device=None, country="US", channel=Channel.ATM))
    assert baseline.session("acc-1") is None


def test_session_window_boundary_and_expiry():
    window = timedelta(hours=CFG["window_hours"])
    baseline = learned()
    attack(baseline, n=1)
    baseline.record(txn("acc-1", T0 + window, amount=THRESHOLD, device=ATTACK_DEVICE, country="US"))
    assert rule_engine.check_account_takeover(baseline, "acc-1")[0]          # exactly at the window edge counts
    late = learned("late")
    attack(late, "late", n=1)
    late.record(txn("late", T0 + window + timedelta(minutes=1), amount=THRESHOLD, device=ATTACK_DEVICE, country="US"))
    assert rule_engine.check_account_takeover(late, "late") == (False, [])   # past the window closes the session


def test_second_takeover_on_new_device_while_session_open_starts_a_new_session():
    baseline = learned()
    first = attack(baseline, n=1)[0]
    second = attack(baseline, n=2, device="DEV-attacker-2", country="JP", start=T0 + timedelta(hours=1))
    session = baseline.session("acc-1")
    assert session.device_id == "DEV-attacker-2" and session.country == "JP"
    triggered, txns = rule_engine.check_account_takeover(baseline, "acc-1")
    assert triggered and {t.transaction_id for t in txns} == {t.transaction_id for t in second}
    baseline.record(first)      # replay of the earlier session start must not resurrect or corrupt it
    assert baseline.session("acc-1").device_id == "DEV-attacker-2"


def test_replayed_transactions_do_not_double_count_or_reopen():
    baseline = learned()
    burst = attack(baseline, n=1)
    baseline.record(burst[0])
    baseline.record(burst[0])
    assert not rule_engine.check_account_takeover(baseline, "acc-1")[0]
    assert len(baseline.session("acc-1").transactions) == 1
    # replayed learning transaction must not shift the baseline mean
    fresh = AccountBaseline(CFG)
    seen = [txn("acc-1", T0 + timedelta(minutes=i)) for i in range(N)]
    for t in seen + seen[:2]:
        fresh.record(t)
    attack(fresh, n=1)
    assert fresh.session("acc-1").baseline_mean == Decimal(BASE_AMOUNT)


def test_accounts_are_isolated():
    baseline = learned("a")
    for i in range(N):
        baseline.record(txn("b", T0 - timedelta(days=1) + timedelta(hours=i), device="DEV-b"))
    attack(baseline, "a")
    assert rule_engine.check_account_takeover(baseline, "a")[0]
    assert baseline.session("b") is None and rule_engine.check_account_takeover(baseline, "b") == (False, [])


def test_qualifies_requires_session_device_type_and_amount():
    baseline = learned()
    first = attack(baseline, n=1)[0]
    session = baseline.session("acc-1")
    assert rule_engine.qualifies_account_takeover(first, session)
    assert not rule_engine.qualifies_account_takeover(txn("acc-1", T0, amount=THRESHOLD, device=HOME_DEVICE, country="US"), session)


def test_summary_is_json_serializable_and_explains_trigger():
    baseline = learned()
    attack(baseline, n=3)
    triggered, txns = rule_engine.check_account_takeover(baseline, "acc-1")
    assert triggered
    summary = rule_engine.summarize_account_takeover(baseline, "acc-1", txns)
    json.dumps(summary)
    for key in ("qualifying_transaction_count", "total_amount", "baseline_mean_amount", "new_device_id", "new_country",
                "known_device_count", "known_countries", "session_start", "window_start", "window_end", "thresholds"):
        assert key in summary
    assert summary["qualifying_transaction_count"] == 3 and summary["new_device_id"] == ATTACK_DEVICE and summary["new_country"] == "US"
    assert Decimal(summary["baseline_mean_amount"]) == Decimal(BASE_AMOUNT)


def test_scenario_rule_map_matrix_and_risk_weight_list_r005():
    rows = list(csv.DictReader((ROOT / "dbt/aml_platform/seeds/scenario_rule_map.csv").open(encoding="utf-8")))
    row = next(r for r in rows if r["scenario_type"] == "account_takeover")
    assert row["expected_rule_id"] == "R-005" and row["expected_rule_name"] == "account_takeover" and row["is_implemented"] == "true"
    matrix = (ROOT / "docs" / "scenario_rule_matrix.md").read_text(encoding="utf-8")
    line = next(l for l in matrix.splitlines() if l.startswith("| account_takeover"))
    assert "R-005" in line and "Implemented" in line and "Not implemented" not in line
    dbt_vars = yaml.safe_load((ROOT / "dbt/aml_platform/dbt_project.yml").read_text(encoding="utf-8"))["vars"]
    assert dbt_vars["risk_rule_weights"]["R-005"] == 3


def test_detector_has_no_ground_truth_dependency():
    for name in ("account_baseline.py", "rule_engine.py"):
        text = (ROOT / "scripts" / "detector" / name).read_text(encoding="utf-8").lower()
        for banned in ("answer_key", "profiles.json", "scenario_id"):
            assert banned not in text, f"{name} must not reference {banned}"


def test_r004_account_history_is_untouched_by_r005():
    text = (ROOT / "scripts" / "detector" / "account_history.py").read_text(encoding="utf-8")
    assert "device" not in text.lower() and "takeover" not in text.lower()


def test_profile_gen_devices_are_deterministic_and_unique():
    path = ROOT / "scripts" / "simulator" / "profiles.json"
    if not path.exists():
        pytest.skip("profiles.json not generated")
    profiles = json.loads(path.read_text(encoding="utf-8"))
    assert all(p["mobile_device_id"] != p["web_device_id"] for p in profiles)
    assert len({p["mobile_device_id"] for p in profiles}) == len(profiles)
    assert len({p["web_device_id"] for p in profiles}) == len(profiles)


def test_end_to_end_stream_ground_truth_vs_r005_alerts(monkeypatch):
    """Drive the real producer logic offline, feed its stream to the R-005 detector, compare with the labels."""
    from unittest.mock import MagicMock
    from scripts.simulator import txn_producer as tp

    path = ROOT / "scripts" / "simulator" / "profiles.json"
    if not path.exists():
        pytest.skip("profiles.json not generated")
    all_profiles = json.loads(path.read_text(encoding="utf-8"))
    pool = random.Random(5).sample(all_profiles, 200)

    logging.disable(logging.CRITICAL)
    conn = MagicMock()
    sent = []
    fake_kafka = MagicMock()
    fake_kafka.produce.side_effect = lambda **kw: sent.append(json.loads(kw["value"]))
    monkeypatch.setattr(tp, "producer", fake_kafka)
    monkeypatch.setattr(tp, "profiles", pool)
    monkeypatch.setattr(tp, "dormant_pool", {})
    monkeypatch.setattr(tp, "random", random.Random(11))
    monkeypatch.setattr(tp, "behavior_rng", random.Random(12))
    for name in ("account_baselines", "account_devices", "current_mobile_device", "visited_countries"):
        monkeypatch.setattr(tp, name, {})
    monkeypatch.setitem(tp.scenario["trigger_possibility"]["capacity_available"], "true_possibility", 0.1)
    monkeypatch.setitem(tp.scenario["trigger_possibility"]["capacity_available"], "false_possibility", 0.9)
    try:
        active, completed = [], []
        now = datetime(2026, 6, 1, 8, tzinfo=timezone.utc)
        for _ in range(7000):
            tp.produce_next_transaction(now, active, completed, conn)
            now += timedelta(seconds=20)
    finally:
        logging.disable(logging.NOTSET)

    labels = {}
    for call in conn.cursor.return_value.execute.call_args_list:
        _, params = call.args
        labels[params[0]] = params[2]
    ato_ids_by_scenario = {}
    for c in completed:
        if c["scenario_type"] == "account_takeover":
            ato_ids_by_scenario[c["scenario_id"]] = c["scenario_length"]
    assert len(ato_ids_by_scenario) >= 3, "not enough takeover scenarios completed to judge"

    from window_state import WindowState
    from account_history import AccountHistory
    window_lengths = yaml.safe_load((ROOT / "configs" / "window_config.yml").read_text(encoding="utf-8"))["window_length"]
    window_state, history = WindowState(window_lengths), AccountHistory(SCN["dormant_activation"])
    baseline = AccountBaseline(CFG)
    alerted, other_rule_hits = [], []
    for payload in sent:
        t = Transaction(**payload)
        baseline.record(t)
        history.record(t)
        for family in ("structuring", "smurfing", "mule_fan_in"):
            window_state.add_transaction(family, t)
        other = (
            (rule_engine.check_structuring(window_state, t.account_id)[0] and rule_engine.qualifies_structuring(t)),
            (rule_engine.check_smurfing(window_state, t.account_id)[0] and rule_engine.qualifies_smurfing(t)),
            (rule_engine.check_mule_fan_in(window_state, t.account_id)[0] and rule_engine.qualifies_mule_fan_in(t)),
            (rule_engine.check_dormant_activation(history, t.account_id)[0] and rule_engine.qualifies_dormant_activation(t)),
        )
        if any(other):
            other_rule_hits.append(t.transaction_id)
        triggered, _ = rule_engine.check_account_takeover(baseline, t.account_id)
        if triggered and rule_engine.qualifies_account_takeover(t, baseline.session(t.account_id)):
            alerted.append(t.transaction_id)

    ato_txn_ids = {tid for tid, kind in labels.items() if kind == "account_takeover"}
    false_positives = [tid for tid in alerted if labels.get(tid) != "account_takeover"]
    assert not false_positives, f"{len(false_positives)} R-005 alerts on non-takeover transactions"
    expected = sum(n - CFG["min_count"] + 1 for n in ato_ids_by_scenario.values())
    assert len([tid for tid in alerted if tid in ato_txn_ids]) >= expected, "takeover series missed or under-alerted"

    ato_cross_alerts = [tid for tid in other_rule_hits if labels.get(tid) == "account_takeover"]
    assert not ato_cross_alerts, f"{len(ato_cross_alerts)} takeover transactions also triggered R-001..R-004"

    structuring = SCN["structuring"]
    band_low, band_high = structuring["threshold"] * structuring["band_low_pct"], structuring["threshold"] * structuring["band_high_pct"]
    for payload in sent:
        if payload["transaction_id"] in ato_txn_ids:
            assert not (band_low <= float(payload["amount"]) <= band_high), "takeover amount inside the structuring band"
            assert payload["txn_type"] == "transfer_out" and payload["device_id"] and payload["channel"] in ("mobile", "web")
