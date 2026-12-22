import json
import random
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from itertools import count
from types import SimpleNamespace
from unittest.mock import MagicMock

import numpy as np
import pytest

from scripts.simulator import txn_consumer, txn_producer


SCENARIO = "account_takeover"
RULES = txn_producer.scenario["scenario_types"][SCENARIO]
START = datetime(2026, 6, 1, 12, tzinfo=timezone.utc)
LEARNING_COUNT = RULES["learning_txn_count"]


def profile(account_id):
    return {
        "account_id": account_id,
        "home_city": "Istanbul",
        "home_country": "TR",
        "mobile_device_id": f"{account_id}-mobile",
        "web_device_id": f"{account_id}-web",
        "preferred_merchant_categories": ["grocery"],
        "avg_amount_mu": 5.0,
        "avg_amount_sigma": 0.5,
        "weekly_txn_frequency": 7.0,
    }


@pytest.fixture
def stream(monkeypatch):
    ids = count(1)
    monkeypatch.setattr(txn_producer, "uuid", SimpleNamespace(uuid4=lambda: uuid.UUID(int=next(ids))))
    monkeypatch.setattr(txn_producer, "producer", MagicMock())
    monkeypatch.setattr(txn_producer, "profiles", [profile("victim")])
    monkeypatch.setattr(txn_producer, "dormant_pool", {})
    monkeypatch.setattr(txn_producer, "ever_dormant", set())
    monkeypatch.setattr(txn_producer, "random", random.Random(73))
    monkeypatch.setattr(txn_producer, "behavior_rng", random.Random(31))
    monkeypatch.setattr(txn_producer, "account_baselines", {})
    monkeypatch.setattr(txn_producer, "account_devices", {})
    monkeypatch.setattr(txn_producer, "current_mobile_device", {})
    monkeypatch.setattr(txn_producer, "visited_countries", {})
    return txn_producer.profiles[0], MagicMock()


def set_channel(monkeypatch, channel):
    for band in txn_producer.config["channel"].values():
        for name in band:
            monkeypatch.setitem(band, name, int(name == channel))
    # Only types allowed on this channel can be drawn, so the forced channel is always reachable.
    weights = txn_producer.config["transaction_type_weights"]
    for txn_type, channels in txn_producer.transaction_type_channels.items():
        monkeypatch.setitem(weights, txn_type, int(channel in channels))


def payloads():
    return [json.loads(call.kwargs["value"]) for call in txn_producer.producer.produce.call_args_list]


@pytest.mark.parametrize("channel, device", [
    ("mobile", "victim-mobile"), ("web", "victim-web"), ("atm", None), ("branch", None),
])
def test_regular_events_use_the_profile_device_for_the_channel(monkeypatch, stream, channel, device):
    victim, conn = stream
    set_channel(monkeypatch, channel)
    monkeypatch.setattr(txn_producer.behavior_rng, "random", lambda: 0.5)
    event = txn_producer.create_transaction_event(START, victim, False, None, conn)
    assert event["channel"] == payloads()[0]["channel"] == channel
    assert event["device_id"] == payloads()[0]["device_id"] == device


def test_phone_change_persists_and_uses_a_separate_draw_from_travel(monkeypatch, stream):
    victim, conn = stream
    set_channel(monkeypatch, "mobile")
    phone_probability = txn_producer.config["account_behavior"]["new_device_probability"]
    draws = iter([0, phone_probability, 0.5])
    monkeypatch.setattr(txn_producer.behavior_rng, "random", lambda: next(draws))
    for _ in range(3):
        txn_producer.create_transaction_event(START, victim, False, None, conn)
    phone_change, trip, back_home = payloads()
    assert phone_change["country"] == back_home["country"] == "TR"
    assert phone_change["device_id"] != victim["mobile_device_id"]
    assert phone_change["device_id"] == trip["device_id"] == back_home["device_id"]
    assert (phone_change["currency"], trip["currency"], back_home["currency"]) == ("TRY", "EUR", "TRY")
    assert txn_producer.visited_countries["victim"] == {"TR", trip["country"]}
    assert trip["country"] != "TR"


def test_backfill_keeps_home_and_current_device_without_behavior_draw(monkeypatch, stream):
    victim, conn = stream
    set_channel(monkeypatch, "mobile")
    txn_producer.current_mobile_device["victim"] = "replacement-phone"
    draw = MagicMock(side_effect=AssertionError("backfill must not draw account behavior"))
    monkeypatch.setattr(txn_producer.behavior_rng, "random", draw)
    earlier = START - timedelta(days=40)
    txn_producer.create_transaction_event(START, victim, False, None, conn, event_time=earlier)
    event, = payloads()
    assert (event["country"], event["device_id"]) == ("TR", "replacement-phone")
    assert datetime.fromisoformat(event["event_time"]) == earlier
    draw.assert_not_called()
    conn.cursor.assert_not_called()


def test_producer_records_only_first_validated_amounts_after_enqueue(monkeypatch, stream):
    victim, conn = stream
    amounts = [120.123, 150.0, 200.5, 300.01, 90.0, 999.0, 1000.0]
    amount_iter = iter(amounts)
    monkeypatch.setattr(txn_producer.np.random, "lognormal", lambda **kwargs: next(amount_iter))
    producer = txn_producer.producer
    producer.produce.side_effect = RuntimeError("enqueue failed")
    with pytest.raises(RuntimeError, match="enqueue failed"):
        txn_producer.create_transaction_event(START, victim, False, None, conn)
    assert "victim" not in txn_producer.account_baselines

    amount_iter = iter(amounts)
    producer.produce.reset_mock(side_effect=True)
    for index in range(len(amounts)):
        before = txn_producer.account_baselines.get("victim", {}).get("count", 0)
        assert before == index
        txn_producer.create_transaction_event(START, victim, False, None, conn, event_time=START)

    expected = [txn_producer.Transaction.model_validate(item).amount for item in payloads()[:LEARNING_COUNT]]
    assert expected == [Decimal(str(amount)).quantize(Decimal("0.01")) for amount in amounts[:LEARNING_COUNT]]
    assert expected[0] == Decimal("120.12")
    assert txn_producer.account_baselines["victim"] == {"count": len(amounts), "amounts": expected}


def test_takeover_victim_must_meet_every_eligibility_condition(monkeypatch, stream):
    victim, _ = stream
    names = ["not-learned", "too-expensive", "all-visited", "busy", "dormant", "no-activity"]
    txn_producer.profiles.extend(profile(name) for name in names)
    monkeypatch.setitem(txn_producer.scenario, "scenario_types", {SCENARIO: {**RULES, "max_amount": 6000}})
    for name in ("victim", *names[:-1]):
        txn_producer.account_baselines[name] = {"count": LEARNING_COUNT, "amounts": [Decimal("1000")] * LEARNING_COUNT}
    txn_producer.account_baselines["not-learned"]["count"] -= 1
    txn_producer.account_baselines["too-expensive"]["amounts"][-1] += Decimal("0.05")
    txn_producer.visited_countries["all-visited"] = {
        loc["country"] for loc in txn_producer.config["account_behavior"]["foreign_locations"]
    }
    txn_producer.dormant_pool["dormant"] = timedelta(days=40)
    active = [{"account_id": "busy"}]
    assert txn_producer.select_scenario(active)[0] == victim
    active.append({"account_id": "victim"})
    assert txn_producer.select_scenario(active) == (None, None)
    structuring = txn_producer.scenario_types["structuring"]
    monkeypatch.setitem(txn_producer.scenario["scenario_types"], "structuring", structuring)
    selected, rules = txn_producer.select_scenario(active)
    assert selected["account_id"] not in {"victim", "busy", "dormant"}
    assert rules == structuring


def test_reactivated_account_remains_ineligible_for_takeover(monkeypatch, stream):
    victim, _ = stream
    account_id = victim["account_id"]
    txn_producer.dormant_pool[account_id] = timedelta(days=40)
    txn_producer.ever_dormant.update(txn_producer.dormant_pool)
    txn_producer.account_baselines[account_id] = {
        "count": LEARNING_COUNT, "amounts": [Decimal("500")] * LEARNING_COUNT,
    }
    monkeypatch.setitem(txn_producer.scenario, "scenario_types", {SCENARIO: RULES})

    assert txn_producer.select_scenario([]) == (None, None)
    txn_producer.dormant_pool.pop(account_id)
    assert txn_producer.select_scenario([]) == (None, None)

    structuring = txn_producer.scenario_types["structuring"]
    monkeypatch.setitem(txn_producer.scenario["scenario_types"], "structuring", structuring)
    assert txn_producer.select_scenario([]) == (victim, structuring)


def test_load_profiles_derives_missing_devices_without_overwriting_existing_ones(tmp_path):
    account_id = "22222222-2222-2222-2222-222222222222"
    path = tmp_path / "legacy.json"
    path.write_text(json.dumps([{"account_id": account_id, "web_device_id": "configured-web"}]), encoding="utf-8")
    loaded, = txn_producer.load_profiles(path)
    assert loaded["mobile_device_id"] == "DEV-" + uuid.uuid5(uuid.UUID(account_id), "mobile").hex[:16]
    assert loaded["web_device_id"] == "configured-web"


def test_device_generation_excludes_profile_and_previously_used_devices(monkeypatch, stream):
    victim, _ = stream
    victim["mobile_device_id"] = "DEV-0000000000000001"
    victim["web_device_id"] = "DEV-0000000000000002"
    txn_producer.account_devices["victim"] = {"DEV-0000000000000003"}
    values = iter([1, 2, 3, 4])
    monkeypatch.setattr(txn_producer.behavior_rng, "getrandbits", lambda _: next(values))
    assert txn_producer.new_device_id(victim) == "DEV-0000000000000004"


@pytest.mark.parametrize("mean, draw_high, cap, expected", [
    ("100", False, RULES["max_amount"], "1500.00"),
    ("500", False, RULES["max_amount"], "3000.00"),
    ("500", True, 2500, "2500.00"),
    ("1500", False, RULES["max_amount"], "9901.00"),
    ("8000", True, RULES["max_amount"], "50000.00"),
])
def test_amounts_meet_thresholds_avoid_structuring_band_and_respect_cap(monkeypatch, stream, mean, draw_high, cap, expected):
    victim, _ = stream
    mean = Decimal(mean)
    txn_producer.account_baselines["victim"] = {"count": LEARNING_COUNT, "amounts": [mean] * LEARNING_COUNT}
    monkeypatch.setattr(txn_producer.behavior_rng, "uniform", lambda low, high: high if draw_high else low)
    details = txn_producer.create_scenario(START, victim, {**RULES, "max_amount": cap})
    assert len(details["takeover_amounts"]) == details["scenario_length"] >= RULES["min_count"]
    for index in range(details["scenario_length"]):
        details["event_index"] = index
        txn_type, amount = txn_producer.get_forced_values(details)
        assert txn_type == "transfer_out"
        assert amount == Decimal(expected) and amount.as_tuple().exponent == -2
        assert max(RULES["min_amount"], mean * RULES["spike_multiplier"]) <= amount <= cap


@pytest.mark.parametrize("overrides, message", [
    ({"series_length": {"min": 1, "max": 1}}, "series_length must be at least min_count"),
    ({"max_amount": 1499}, "amount bounds cannot meet"),
    ({"max_amount": 9000}, "max_amount cannot avoid"),
])
def test_takeover_rejects_impossible_config(monkeypatch, stream, overrides, message):
    victim, _ = stream
    txn_producer.account_baselines["victim"] = {"count": LEARNING_COUNT, "amounts": [Decimal("1500")] * LEARNING_COUNT}
    monkeypatch.setattr(txn_producer.behavior_rng, "uniform", lambda low, high: low)
    with pytest.raises(ValueError, match=message):
        txn_producer.create_scenario(START, victim, {**RULES, **overrides})


def test_takeover_series_keeps_its_plan_labels_and_exclusive_alerts_when_sent_late(monkeypatch, stream):
    victim, conn = stream
    set_channel(monkeypatch, "mobile")
    monkeypatch.setattr(txn_producer.np.random, "lognormal", lambda **kwargs: 500.0)
    for minutes_ago in range(LEARNING_COUNT, 0, -1):
        learning_time = START - timedelta(minutes=minutes_ago)
        txn_producer.create_transaction_event(learning_time, victim, False, None, conn, event_time=learning_time)
    first_destination = txn_producer.config["account_behavior"]["foreign_locations"][0]["country"]
    txn_producer.visited_countries["victim"].add(first_destination)
    monkeypatch.setitem(txn_producer.scenario, "scenario_types", {SCENARIO: RULES})
    monkeypatch.setitem(txn_producer.scenario["trigger_possibility"], "capacity_available", {
        "true_possibility": 1, "false_possibility": 0,
    })
    active, completed = [], []
    txn_producer.produce_next_transaction(START, active, completed, conn)
    details, = active
    due_times = details["due_times"].copy()
    for _ in due_times:
        txn_producer.produce_next_transaction(START + timedelta(days=2), active, completed, conn)

    baseline = txn_consumer.AccountBaseline(RULES)
    history = txn_consumer.AccountHistory(txn_consumer.dormant_activation_config)
    window = txn_consumer.WindowState(txn_consumer.window_config)
    learned, series = payloads()[:LEARNING_COUNT], payloads()[LEARNING_COUNT:]
    assert active == [] and completed == [details]
    assert details["event_index"] == len(series) == details["scenario_length"]
    assert txn_producer.account_baselines["victim"] == {
        "count": LEARNING_COUNT + len(series), "amounts": [Decimal("500.0")] * LEARNING_COUNT,
    }
    location = details["takeover_location"]
    assert location["country"] not in {"TR", first_destination}
    assert [datetime.fromisoformat(item["event_time"]) for item in series] == [START, *due_times]
    gap_config = RULES["inter_transaction_gap_minutes"]
    for previous, current in zip([START, *due_times], due_times):
        assert timedelta(minutes=gap_config["min"]) <= current - previous <= timedelta(minutes=gap_config["max"])
    assert due_times[-1] <= START + timedelta(hours=RULES["window_hours"])
    assert all(set(item) == set(txn_producer.Transaction.model_fields) for item in series)
    assert {(item["device_id"], item["city"], item["country"], item["channel"], item["currency"]) for item in series} == {
        (details["takeover_device_id"], location["city"], location["country"], details["takeover_channel"], "EUR"),
    }
    assert details["takeover_device_id"] != victim["mobile_device_id"]
    labels = [call.args[1][:3] for call in conn.cursor.return_value.execute.call_args_list]
    assert labels == [(item["transaction_id"], details["scenario_id"], SCENARIO) for item in series]

    monkeypatch.setattr(txn_consumer, "execute_values", MagicMock())
    alerts = [
        txn_consumer.evaluate_transaction(
            MagicMock(), window, history, baseline, MagicMock(), "alerts", txn_consumer.Transaction.model_validate(item),
        )
        for item in [*learned, *series]
    ]
    assert alerts[:LEARNING_COUNT + RULES["min_count"] - 1] == [[]] * (LEARNING_COUNT + RULES["min_count"] - 1)
    assert [[alert.rule_id for alert in result] for result in alerts[LEARNING_COUNT + RULES["min_count"] - 1:]] == [
        ["R-005"]
    ] * (len(series) - RULES["min_count"] + 1)


def test_takeover_selection_planning_and_emission_leave_main_rngs_unchanged(monkeypatch, stream):
    victim, conn = stream
    txn_producer.profiles.append(profile("other"))
    txn_producer.account_baselines["victim"] = {
        "count": LEARNING_COUNT, "amounts": [Decimal("100")] * LEARNING_COUNT,
    }
    monkeypatch.setitem(txn_producer.scenario, "scenario_types", {SCENARIO: RULES})
    python_state = txn_producer.random.getstate()
    numpy_state = np.random.get_state()
    selected, rules = txn_producer.select_scenario([])
    assert selected == victim
    details = txn_producer.create_scenario(START, selected, rules)
    txn_producer.create_transaction_event(START, selected, True, details, conn)
    assert txn_producer.random.getstate() == python_state
    current_numpy_state = np.random.get_state()
    assert current_numpy_state[0] == numpy_state[0]
    np.testing.assert_array_equal(current_numpy_state[1], numpy_state[1])
    assert current_numpy_state[2:] == numpy_state[2:]


def test_legitimate_behavior_does_not_change_the_main_random_draws(monkeypatch, stream):
    victim, conn = stream
    set_channel(monkeypatch, "mobile")
    rng = txn_producer.random
    initial_state = rng.getstate()
    draws = iter([0.5, 0.0])
    monkeypatch.setattr(txn_producer.behavior_rng, "random", lambda: next(draws))
    txn_producer.create_transaction_event(START, victim, False, None, conn)
    regular_state = rng.getstate()
    rng.setstate(initial_state)
    txn_producer.create_transaction_event(START, victim, False, None, conn)
    assert rng.getstate() == regular_state
    assert payloads()[0]["device_id"] != payloads()[1]["device_id"]
