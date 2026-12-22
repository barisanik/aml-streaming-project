import json
import random
import sys
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from itertools import count
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts" / "simulator"))

import txn_consumer
import txn_producer


SCENARIO = "dormant_activation"
RULES = txn_producer.scenario["scenario_types"][SCENARIO]
START = datetime(2026, 6, 1, 12, tzinfo=timezone.utc)
WALL_TIME = datetime(2026, 12, 9, 12, tzinfo=timezone.utc)
REFERENCE = datetime(2026, 1, 1, tzinfo=timezone.utc)


def profile(account_id, time_since_activity):
    return {
        "account_id": account_id,
        "mobile_device_id": f"{account_id}-mobile",
        "web_device_id": f"{account_id}-web",
        "last_activity_at": (REFERENCE - time_since_activity).isoformat(),
        "home_city": "Istanbul",
        "home_country": "TR",
        "preferred_merchant_categories": ["grocery"],
        "avg_amount_mu": 5.0,
        "avg_amount_sigma": 0.5,
        "weekly_txn_frequency": 7.0,
    }


@pytest.fixture
def stream(monkeypatch):
    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return WALL_TIME.astimezone(tz)

    rng = random.Random(1)
    ids = count(1)
    producer = MagicMock()
    conn = MagicMock()
    monkeypatch.setattr(txn_producer, "random", rng)
    monkeypatch.setattr(txn_producer, "uuid", SimpleNamespace(uuid4=lambda: uuid.UUID(int=next(ids))))
    monkeypatch.setattr(txn_producer, "datetime", FixedDateTime)
    monkeypatch.setattr(txn_producer, "producer", producer)
    monkeypatch.setattr(txn_producer.np.random, "lognormal", lambda **kwargs: 120.0)
    monkeypatch.setitem(txn_producer.scenario["trigger_possibility"], "capacity_available", {
        "true_possibility": 1,
        "false_possibility": 0,
    })
    return producer, conn


def configure_profiles(monkeypatch, profiles, *scenario_names):
    monkeypatch.setattr(txn_producer, "profiles", profiles)
    monkeypatch.setattr(txn_producer, "dormant_pool", txn_producer.build_dormant_pool(profiles, RULES["min_dormant_days"]))
    monkeypatch.setitem(txn_producer.scenario, "scenario_types", {
        name: txn_producer.scenario["scenario_types"][name] for name in scenario_names
    })


def payloads(producer):
    return [json.loads(call.kwargs["value"]) for call in producer.produce.call_args_list]


def test_pool_uses_latest_profile_activity_and_excludes_exactly_30_days():
    dormant_gap = timedelta(days=30, seconds=1)
    profiles = [
        profile("dormant", dormant_gap),
        profile("boundary", timedelta(days=30)),
        profile("recent", timedelta()),
    ]
    assert txn_producer.build_dormant_pool(profiles, 30) == {"dormant": dormant_gap}
    assert txn_producer.build_dormant_pool([], 30) == {}


def test_dormant_account_is_excluded_from_normal_and_other_scenario_traffic(monkeypatch, stream):
    producer, conn = stream
    dormant = profile("dormant", timedelta(days=40))
    recent = profile("recent", timedelta())
    configure_profiles(monkeypatch, [dormant, recent], "structuring")
    active = []
    completed = []

    txn_producer.produce_next_transaction(START, active, completed, conn, allow_new_scenarios=False)
    txn_producer.produce_next_transaction(START, active, completed, conn)

    assert [payload["account_id"] for payload in payloads(producer)] == ["recent", "recent"]
    assert len(active) == 1
    assert active[0]["account_id"] == "recent"
    assert active[0]["scenario_type"] == "structuring"
    assert conn.cursor.return_value.execute.call_count == 1


@pytest.mark.parametrize("profile_gap, expected_gap", [
    (timedelta(days=30, hours=12), timedelta(days=31)),
    (timedelta(days=47, hours=6), timedelta(days=47, hours=6)),
])
def test_producer_backfills_then_labels_the_series_and_releases_the_account(monkeypatch, stream, profile_gap, expected_gap):
    producer, conn = stream
    dormant = profile("dormant", profile_gap)
    recent = profile("recent", timedelta())
    configure_profiles(monkeypatch, [dormant, recent], SCENARIO)
    active = []
    completed = []

    txn_producer.produce_next_transaction(START, active, completed, conn)
    assert "dormant" in txn_producer.dormant_pool
    assert len(active) == 1
    scheduled_times = active[0]["due_times"].copy()
    assert len(payloads(producer)) == 2
    for _ in scheduled_times:
        txn_producer.produce_next_transaction(START + timedelta(days=2), active, completed, conn)

    assert not active
    backfill, *series = payloads(producer)
    assert backfill["account_id"] == "dormant"
    assert datetime.fromisoformat(backfill["event_time"]) == START - expected_gap
    assert datetime.fromisoformat(backfill["produced_at"]) == WALL_TIME
    assert [datetime.fromisoformat(payload["event_time"]) for payload in series] == [START, *scheduled_times]
    assert completed[0]["event_index"] == completed[0]["scenario_length"] == len(series)

    labels = [call.args[1] for call in conn.cursor.return_value.execute.call_args_list]
    assert [(row[0], row[2]) for row in labels] == [
        (payload["transaction_id"], SCENARIO) for payload in series
    ]
    assert all(set(payload) == set(txn_producer.Transaction.model_fields) for payload in [backfill, *series])

    history = txn_consumer.AccountHistory(RULES)
    for payload in [backfill, *series]:
        history.record(txn_consumer.Transaction.model_validate(payload))
    triggered, qualifying = txn_consumer.check_dormant_activation(history, "dormant")
    assert triggered
    assert len(qualifying) == len(series)
    assert txn_producer.dormant_pool == {}

    monkeypatch.setattr(txn_producer, "profiles", [dormant])
    txn_producer.produce_next_transaction(START + timedelta(days=2), active, completed, conn, allow_new_scenarios=False)
    assert payloads(producer)[-1]["account_id"] == "dormant"
    assert conn.cursor.return_value.execute.call_count == len(series)


@pytest.mark.parametrize("length", [3, 4, 5])
def test_series_amounts_meet_thresholds_even_at_the_lowest_draw(monkeypatch, stream, length):
    monkeypatch.setattr(txn_producer.random, "randint", lambda lower, upper: lower)
    rules = {**RULES, "series_length": {"min": length, "max": length}}
    details = txn_producer.create_scenario(START, profile("dormant", timedelta(days=40)), rules)
    amounts = []
    for index in range(length):
        details["event_index"] = index
        txn_type, amount = txn_producer.get_forced_values(details)
        assert txn_type == rules["forced_txn_type"]
        assert isinstance(amount, Decimal)
        assert rules["min_amount"] <= amount <= rules["max_amount"]
        amounts.append(amount)

    assert len(amounts) >= rules["min_count"]
    assert sum(amounts) >= rules["min_total_amount"]


@pytest.mark.parametrize("overrides, message", [
    ({"series_length": {"min": 1, "max": 1}}, "series_length must be at least min_count"),
    ({"max_amount": 1999}, "amount bounds cannot meet min_total_amount"),
])
def test_impossible_series_config_is_rejected(stream, overrides, message):
    with pytest.raises(ValueError, match=message):
        txn_producer.create_scenario(START, profile("dormant", timedelta(days=40)), {**RULES, **overrides})


@pytest.mark.parametrize("dormant_is_busy", [False, True])
def test_normal_traffic_continues_without_available_dormant_accounts(monkeypatch, stream, dormant_is_busy):
    producer, conn = stream
    profiles = [profile("recent", timedelta())]
    active = []
    if dormant_is_busy:
        profiles.append(profile("dormant", timedelta(days=40)))
        active.append({"account_id": "dormant", "due_times": [START + timedelta(hours=1)]})
    configure_profiles(monkeypatch, profiles, SCENARIO)

    txn_producer.produce_next_transaction(START, active, [], conn)

    assert [payload["account_id"] for payload in payloads(producer)] == ["recent"]
    assert len(active) == int(dormant_is_busy)
    conn.cursor.assert_not_called()
