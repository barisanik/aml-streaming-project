import json
import random
import uuid
from collections import Counter
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import MagicMock

import pytest

from scripts.simulator import txn_producer
from shared.schemas import Channel, TxnType


START = datetime(2026, 6, 1, 0, tzinfo=timezone.utc)
SCENARIOS = txn_producer.scenario["scenario_types"]
FORCED_SCENARIOS = [name for name in SCENARIOS if name != txn_producer.ACCOUNT_TAKEOVER]
DEVICE_CHANNELS = {Channel.MOBILE.value, Channel.WEB.value}


def profile(index):
    account_id = str(uuid.UUID(int=index + 1))
    return {
        "account_id": account_id,
        "home_city": "Istanbul",
        "home_country": "TR",
        "mobile_device_id": f"{account_id}-mobile",
        "web_device_id": f"{account_id}-web",
        "preferred_merchant_categories": ["grocery"],
        "avg_amount_mu": 5.0,
        "avg_amount_sigma": 0.5,
    }


@pytest.fixture
def stream(monkeypatch):
    profiles = [profile(index) for index in range(12)]
    monkeypatch.setattr(txn_producer, "producer", MagicMock())
    monkeypatch.setattr(txn_producer, "logging", MagicMock())
    monkeypatch.setattr(txn_producer, "profiles", profiles)
    monkeypatch.setattr(txn_producer, "dormant_pool", {})
    monkeypatch.setattr(txn_producer, "ever_dormant", set())
    monkeypatch.setattr(txn_producer, "random", random.Random(5))
    monkeypatch.setattr(txn_producer, "behavior_rng", random.Random(6))
    monkeypatch.setattr(txn_producer, "account_baselines", {})
    monkeypatch.setattr(txn_producer, "account_devices", {})
    monkeypatch.setattr(txn_producer, "current_mobile_device", {})
    monkeypatch.setattr(txn_producer, "visited_countries", {})
    return profiles, MagicMock()


def payloads():
    return [json.loads(call.kwargs["value"]) for call in txn_producer.producer.produce.call_args_list]


def assert_compatible(payload):
    assert payload["channel"] in txn_producer.transaction_type_channels[payload["txn_type"]], payload
    if payload["channel"] in DEVICE_CHANNELS:
        assert payload["device_id"], payload
    else:
        assert payload["device_id"] is None, payload


def test_mapping_covers_every_txn_type_with_valid_channels():
    mapping = txn_producer.transaction_type_channels
    assert set(mapping) == {t.value for t in TxnType}
    channels = {c.value for c in Channel}
    for allowed in mapping.values():
        assert allowed and set(allowed) <= channels
    for cash in (TxnType.CASH_DEPOSIT.value, TxnType.CASH_WITHDRAWAL.value):
        assert set(mapping[cash]) == {Channel.ATM.value, Channel.BRANCH.value}
    assert set(txn_producer.TAKEOVER_CHANNELS) <= set(mapping[SCENARIOS["account_takeover"]["forced_txn_type"]])


@pytest.mark.parametrize("mapping, message", [
    (None, "must be a mapping"),
    ({t.value: ["mobile"] for t in TxnType if t is not TxnType.CASH_DEPOSIT}, "missing=\\['cash_deposit'\\]"),
    ({**{t.value: ["mobile"] for t in TxnType}, "wire": ["web"]}, "unknown=\\['wire'\\]"),
    ({**{t.value: ["mobile"] for t in TxnType}, "cash_deposit": ["atm", "pos"]}, "invalid channels"),
    ({**{t.value: ["mobile"] for t in TxnType}, "card_payment": []}, "non-empty list"),
])
def test_loader_rejects_incomplete_or_invalid_mapping(mapping, message):
    with pytest.raises(ValueError, match=message):
        txn_producer.load_transaction_type_channels({"transaction_type_channels": mapping})


def test_loader_returns_channels_in_enum_order():
    mapping = {t.value: ["web", "atm", "mobile"] for t in TxnType}
    loaded = txn_producer.load_transaction_type_channels({"transaction_type_channels": mapping})
    assert set(loaded.values()) == {("mobile", "web", "atm")}


def test_organic_events_never_pair_a_type_with_a_disallowed_channel(stream):
    profiles, conn = stream
    for index in range(4000):
        event_time = START + timedelta(minutes=17 * index)    # walks through every time band
        txn_producer.create_transaction_event(event_time, profiles[index % len(profiles)], False, None, conn)
    sent = payloads()
    assert len(sent) == 4000
    for payload in sent:
        assert_compatible(payload)
    pairs = Counter((payload["txn_type"], payload["channel"]) for payload in sent)
    assert {txn_type for txn_type, _ in pairs} == {t.value for t in TxnType}
    assert {channel for _, channel in pairs} == {c.value for c in Channel}


def test_channel_draw_uses_band_weights_restricted_to_allowed_channels(monkeypatch, stream):
    night = START.replace(hour=3)    # night band: branch weight 0, so cash goes to the ATM only
    cash = Counter(txn_producer.choose_channel(TxnType.CASH_DEPOSIT.value, night) for _ in range(300))
    assert cash == {Channel.ATM.value: 300}
    for band in txn_producer.config["channel"].values():
        for name in (Channel.ATM.value, Channel.BRANCH.value):
            monkeypatch.setitem(band, name, 0)
    fallback = Counter(txn_producer.choose_channel(TxnType.CASH_WITHDRAWAL.value, night) for _ in range(400))
    assert set(fallback) == {Channel.ATM.value, Channel.BRANCH.value}
    assert min(fallback.values()) > 120


@pytest.mark.parametrize("name", FORCED_SCENARIOS)
def test_forced_type_scenario_events_use_a_compatible_channel(stream, name):
    profiles, conn = stream
    rules = SCENARIOS[name]
    forced = rules["forced_txn_type"]
    for repeat in range(15):
        details = txn_producer.create_scenario(START, profiles[0], rules)
        for index in range(details["scenario_length"]):
            event_time = START + timedelta(hours=repeat * 7 + index)
            txn_producer.create_transaction_event(event_time, profiles[0], True, details, conn)
    sent = payloads()
    assert sent and all(payload["txn_type"] == forced for payload in sent)
    for payload in sent:
        assert_compatible(payload)
    assert {payload["channel"] for payload in sent} == set(txn_producer.transaction_type_channels[forced])


def test_takeover_events_keep_channel_device_and_location_plan(monkeypatch, stream):
    profiles, conn = stream
    rules = SCENARIOS["account_takeover"]
    victim = profiles[0]
    txn_producer.account_baselines[victim["account_id"]] = {
        "count": rules["learning_txn_count"], "amounts": [Decimal("500")] * rules["learning_txn_count"],
    }
    choices = []
    real_choice = txn_producer.behavior_rng.choice
    monkeypatch.setattr(txn_producer.behavior_rng, "choice", lambda seq: choices.append(seq) or real_choice(seq))
    main_state = txn_producer.random.getstate()
    for repeat in range(20):
        details = txn_producer.create_scenario(START, victim, rules)
        # The channel is still drawn by behavior_rng from (mobile, web), exactly as before the mapping.
        assert choices[-1] == (Channel.MOBILE.value, Channel.WEB.value)
        location = details["takeover_location"]
        for index in range(details["scenario_length"]):
            event_time = START + timedelta(hours=repeat, minutes=index)    # includes night and evening bands
            txn_producer.create_transaction_event(event_time, victim, True, details, conn)
        series = payloads()[-details["scenario_length"]:]
        for payload in series:
            assert payload["txn_type"] == TxnType.TRANSFER_OUT.value
            assert payload["channel"] == details["takeover_channel"] in DEVICE_CHANNELS
            assert payload["device_id"] == details["takeover_device_id"]
            assert (payload["city"], payload["country"]) == (location["city"], location["country"])
            assert_compatible(payload)
        txn_producer.visited_countries[victim["account_id"]] = {"TR"}
    assert txn_producer.random.getstate() == main_state    # takeover still never touches the main random stream


@pytest.mark.parametrize("channel", [Channel.ATM.value, Channel.BRANCH.value])
def test_cash_channels_never_carry_a_device(monkeypatch, stream, channel):
    profiles, conn = stream
    for band in txn_producer.config["channel"].values():
        for name in band:
            monkeypatch.setitem(band, name, int(name == channel))
    for index in range(300):
        txn_producer.create_transaction_event(START.replace(hour=10), profiles[index % 12], False, None, conn)
    sent = payloads()
    by_channel = Counter(payload["channel"] for payload in sent)
    assert by_channel[channel] > 0
    for payload in sent:
        assert_compatible(payload)
        if payload["channel"] == channel:
            assert payload["device_id"] is None
