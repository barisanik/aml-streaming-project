# tests/test_amount_precision.py
# Every amount is a Decimal at cent precision from the moment the producer draws it,
# so the Kafka payload, the consumer's memory, the rule inputs, alert window summaries
# and raw.transactions (numeric(18, 2)) all carry the same value.

import json
import random
import sys
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from itertools import count
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts" / "simulator"))

import txn_consumer
import txn_producer
from schemas import Transaction, to_cents


START = datetime(2026, 6, 1, 12, tzinfo=timezone.utc)
SCENARIO_TYPES = txn_producer.scenario["scenario_types"]
STRUCTURING = SCENARIO_TYPES["structuring"]
SMURFING = SCENARIO_TYPES["smurfing"]
MULE = SCENARIO_TYPES["mule_fan_in"]
DORMANT = SCENARIO_TYPES["dormant_activation"]
TAKEOVER = SCENARIO_TYPES["account_takeover"]
BAND_LOW = Decimal(str(STRUCTURING["threshold"])) * Decimal(str(STRUCTURING["band_low_pct"]))
BAND_HIGH = Decimal(str(STRUCTURING["threshold"])) * Decimal(str(STRUCTURING["band_high_pct"]))
RAW_AMOUNT = 9869.921261482757      # value seen unrounded in alert window summaries


def profile(account_id):
    return {
        "account_id": account_id,
        "mobile_device_id": f"{account_id}-mobile",
        "web_device_id": f"{account_id}-web",
        "home_city": "Istanbul",
        "home_country": "TR",
        "preferred_merchant_categories": ["grocery"],
        "avg_amount_mu": 5.0,
        "avg_amount_sigma": 0.5,
    }


PROFILES = [profile(f"00000000-0000-0000-0000-{index:012d}") for index in range(12)]


def is_cents(amount):
    return isinstance(amount, Decimal) and amount.as_tuple().exponent == -2


class FixedUniform(random.Random):
    """Random stream whose uniform draws return fixed values in order (then the upper bound)."""

    def __init__(self, seed, uniform_values=()):
        super().__init__(seed)
        self.uniform_values = list(uniform_values)

    def uniform(self, a, b):
        return self.uniform_values.pop(0) if self.uniform_values else b


@pytest.fixture
def stream(monkeypatch):
    ids = count(1)
    monkeypatch.setattr(txn_producer, "uuid", SimpleNamespace(uuid4=lambda: uuid.UUID(int=next(ids))))
    monkeypatch.setattr(txn_producer, "producer", MagicMock())
    monkeypatch.setattr(txn_producer, "profiles", PROFILES)
    monkeypatch.setattr(txn_producer, "dormant_pool", {})
    monkeypatch.setattr(txn_producer, "ever_dormant", set())
    monkeypatch.setattr(txn_producer, "random", random.Random(5))
    monkeypatch.setattr(txn_producer, "behavior_rng", random.Random(6))
    monkeypatch.setattr(txn_producer, "account_baselines", {})
    monkeypatch.setattr(txn_producer, "account_devices", {})
    monkeypatch.setattr(txn_producer, "current_mobile_device", {})
    monkeypatch.setattr(txn_producer, "visited_countries", {})
    return PROFILES[0], MagicMock()


def last_payload_bytes():
    return txn_producer.producer.produce.call_args.kwargs["value"]


def consume(payload_bytes):
    """Parse a Kafka message the way the consumer does and return (transaction, raw.transactions row)."""
    transaction = txn_consumer.parse_transaction(payload_bytes, MagicMock(), "dlq")
    assert transaction is not None
    with patch.object(txn_consumer, "execute_values") as execute_values:
        txn_consumer.flush_buffer(MagicMock(), [transaction])
    _, _, rows = execute_values.call_args.args
    return transaction, rows[0]


# ── Shared helper: to_cents ────────────────────────────────────────────────

@pytest.mark.parametrize("raw, expected", [
    (RAW_AMOUNT, "9869.92"),
    (0.125, "0.13"),                    # half away from zero, as PostgreSQL numeric rounds
    (Decimal("2.675"), "2.68"),
    ("8499.995", "8500.00"),
    (1500, "1500.00"),
    (0.1, "0.10"),                      # float goes through repr, not its binary expansion
])
def test_to_cents_returns_two_place_decimal_rounded_half_up(raw, expected):
    amount = to_cents(raw)
    assert amount == Decimal(expected) and is_cents(amount)


def test_transaction_schema_stores_amount_at_cent_precision():
    data = {
        "transaction_id": "t", "account_id": "a", "counterparty_id": "c", "amount": RAW_AMOUNT,
        "currency": "TRY", "txn_type": "transfer_out", "channel": "web", "city": "Istanbul",
        "country": "TR", "event_time": START, "produced_at": START,
    }
    transaction = Transaction(**data)
    assert transaction.amount == Decimal("9869.92") and is_cents(transaction.amount)
    assert transaction.model_dump(mode="json")["amount"] == "9869.92"


# ── (a) Every generated amount is a two-place Decimal ──────────────────────

def test_organic_amounts_are_two_place_decimals(monkeypatch, stream):
    victim, conn = stream
    for _ in range(200):
        event = txn_producer.create_transaction_event(START, victim, False, None, conn)
        payload = json.loads(last_payload_bytes())
        assert is_cents(event["amount"])
        assert payload["amount"] == str(event["amount"])

    monkeypatch.setattr(txn_producer.np.random, "lognormal", lambda **kwargs: RAW_AMOUNT)
    event = txn_producer.create_transaction_event(START, victim, False, None, conn)
    assert event["amount"] == Decimal("9869.92")
    assert json.loads(last_payload_bytes())["amount"] == "9869.92"


@pytest.mark.parametrize("rules", [STRUCTURING, SMURFING], ids=["structuring", "smurfing"])
def test_structuring_and_smurfing_amounts_are_two_place_decimals_inside_the_band(monkeypatch, rules):
    if rules is STRUCTURING:
        low, high = BAND_LOW, BAND_HIGH
    else:
        low, high = Decimal(str(rules["min_amount"])), Decimal(str(rules["max_amount"]))
    details = {"scenario_type": rules["name"], "rules": rules}
    monkeypatch.setattr(txn_producer, "random", random.Random(11))
    for _ in range(500):
        txn_type, amount = txn_producer.get_forced_values(details)
        assert txn_type == rules["forced_txn_type"]
        assert is_cents(amount) and low <= amount <= high


@pytest.mark.parametrize("seed", range(20))
def test_mule_amounts_are_two_place_decimals_meeting_the_total(monkeypatch, stream, seed):
    monkeypatch.setattr(txn_producer, "random", random.Random(seed))
    details = txn_producer.create_scenario(START, PROFILES[0], MULE)
    amounts = details["mule_amounts"]
    assert all(is_cents(amount) for amount in amounts)
    assert all(MULE["min_amount"] <= amount <= MULE["max_amount"] for amount in amounts)
    assert sum(amounts) >= MULE["min_total_amount"]


def test_mule_amounts_at_the_lowest_draw_still_meet_the_total_after_rounding(monkeypatch, stream):
    # 40000 / 12 = 3333.333...: rounding the floor half up alone would give 3333.33 * 12 < 40000.
    length = 12
    rules = {**MULE, "series_length": {"min": length, "max": length}, "min_total_amount": 40000}
    floor = rules["min_total_amount"] / length
    monkeypatch.setattr(txn_producer, "random", FixedUniform(3, [floor] * length))
    details = txn_producer.create_scenario(START, PROFILES[0], rules)
    assert details["mule_amounts"] == [Decimal("3333.34")] * length
    assert sum(details["mule_amounts"]) >= rules["min_total_amount"]


@pytest.mark.parametrize("seed", range(10))
def test_dormant_amounts_are_two_place_decimals(monkeypatch, stream, seed):
    monkeypatch.setattr(txn_producer, "random", random.Random(seed))
    details = txn_producer.create_scenario(START, PROFILES[0], DORMANT)
    assert all(is_cents(amount) for amount in details["dormant_amounts"])


@pytest.mark.parametrize("mean", ["120.123", "333.337", "999.999", "1650.005"])
def test_takeover_amounts_are_two_place_decimals_outside_the_structuring_band(monkeypatch, mean):
    monkeypatch.setattr(txn_producer, "behavior_rng", random.Random(9))
    mean = Decimal(mean)
    floor = max(Decimal(str(TAKEOVER["min_amount"])), mean * Decimal(str(TAKEOVER["spike_multiplier"])))
    for _ in range(50):
        for amount in txn_producer.plan_takeover_amounts(TAKEOVER, mean, 5):
            assert is_cents(amount)
            assert floor <= amount <= TAKEOVER["max_amount"]
            assert not BAND_LOW <= amount <= BAND_HIGH


# ── (b) Kafka payload, consumer memory and the DB row carry the same value ─

def test_kafka_payload_consumer_memory_and_db_row_hold_the_same_amount(monkeypatch, stream):
    victim, conn = stream
    monkeypatch.setattr(txn_producer.np.random, "lognormal", lambda **kwargs: RAW_AMOUNT)
    events = [txn_producer.create_transaction_event(START, victim, False, None, conn)]
    payloads = [last_payload_bytes()]
    structuring = {"scenario_id": "s-1", "scenario_type": "structuring", "rules": STRUCTURING}
    events.append(txn_producer.create_transaction_event(START, victim, True, structuring, conn))
    payloads.append(last_payload_bytes())

    for event, payload_bytes in zip(events, payloads):
        sent = json.loads(payload_bytes)["amount"]
        transaction, row = consume(payload_bytes)
        db_amount = row[3]
        assert sent == str(event["amount"]) == str(transaction.amount) == str(db_amount)
        assert is_cents(db_amount)
        # numeric(18, 2) would store the same value: rounding it again changes nothing.
        assert to_cents(db_amount) == db_amount


def test_consumer_rounds_an_unrounded_legacy_payload_like_the_database(stream):
    victim, conn = stream
    txn_producer.create_transaction_event(START, victim, False, None, conn)
    payload = json.loads(last_payload_bytes())
    payload["amount"] = "9869.925"      # a message produced before the fix
    transaction, row = consume(json.dumps(payload).encode("utf-8"))
    assert transaction.amount == row[3] == Decimal("9869.93")


# ── (c) Alert window summaries carry two-place amounts ─────────────────────

def raw_transaction(index, amount, txn_type="cash_deposit", counterparty="ATM-1"):
    payload = {
        "transaction_id": f"t-{index}", "account_id": "acc-1", "counterparty_id": counterparty,
        "amount": amount, "currency": "TRY", "txn_type": txn_type, "channel": "branch",
        "city": "Istanbul", "country": "TR", "event_time": START.isoformat(),
        "produced_at": START.isoformat(), "device_id": None,
    }
    return json.dumps(payload).encode("utf-8")


def test_structuring_alert_window_summary_amounts_have_two_places():
    raw_amounts = [RAW_AMOUNT, 8712.3456789, 9001.005]
    transactions = [
        txn_consumer.parse_transaction(raw_transaction(i, amount), MagicMock(), "dlq")
        for i, amount in enumerate(raw_amounts)
    ]
    with patch.object(txn_consumer, "execute_values") as execute_values:
        alert = txn_consumer.write_alert(
            MagicMock(), transactions[-1], "R-001", "structuring", "high", transactions, START,
        )
    stored_summary = execute_values.call_args.args[2][0][6].adapted
    producer = MagicMock()
    txn_consumer.publish_alert(producer, "alerts", alert)
    published_summary = json.loads(producer.produce.call_args.kwargs["value"])["window_summary"]

    for summary in (stored_summary, published_summary):
        amounts = [item["amount"] for item in summary["transactions"]]
        assert amounts == ["9869.92", "8712.35", "9001.01"]


def test_mule_summary_total_has_two_places():
    transactions = [
        txn_consumer.parse_transaction(
            raw_transaction(i, 2857.142857142857, "transfer_in", f"src-{i}"), MagicMock(), "dlq",
        )
        for i in range(7)
    ]
    summary = txn_consumer.summarize_mule_fan_in(transactions)
    assert summary["total_amount"] == "19999.98"


# ── (d) Rule boundaries hold after rounding ────────────────────────────────

@pytest.mark.parametrize("draw, expected", [
    (8500.0, "8500.00"),
    (8500.004, "8500.00"),
    (9899.995, "9900.00"),      # rounds up onto the upper edge, still inside
    (9900.0, "9900.00"),
    (9900.004, "9900.00"),      # beyond the edge: clamped, never 9900.01
    (8499.996, "8500.00"),      # below the edge: clamped to the lowest cent inside
])
def test_structuring_amounts_stay_inside_the_rule_band_after_rounding(monkeypatch, draw, expected):
    monkeypatch.setattr(txn_producer, "random", FixedUniform(1, [draw]))
    _, amount = txn_producer.get_forced_values({"scenario_type": "structuring", "rules": STRUCTURING})
    assert amount == Decimal(expected) and is_cents(amount)
    assert txn_consumer.qualifies_structuring(SimpleNamespace(amount=amount))


@pytest.mark.parametrize("draw, expected", [(49.996, "50.00"), (1000.004, "1000.00")])
def test_smurfing_amounts_stay_inside_the_rule_band_after_rounding(monkeypatch, draw, expected):
    monkeypatch.setattr(txn_producer, "random", FixedUniform(1, [draw]))
    txn_type, amount = txn_producer.get_forced_values({"scenario_type": "smurfing", "rules": SMURFING})
    assert amount == Decimal(expected)
    assert txn_consumer.qualifies_smurfing(SimpleNamespace(amount=amount, txn_type=SimpleNamespace(value=txn_type)))


def test_bounded_cents_rejects_bounds_without_a_cent_inside():
    with pytest.raises(ValueError, match="hold no cent value"):
        txn_producer.bounded_cents(1.0, 1.001, 1.009)


@pytest.mark.parametrize("raw", [Decimal("8499.996"), Decimal("9900.004"), Decimal("9000.00")])
def test_takeover_amount_rounding_onto_the_band_is_moved_out_of_it(monkeypatch, raw):
    mean = Decimal("1000")
    multiplier = raw / mean
    # Draws: amount multiplier, min_amount factor, band escape offset.
    monkeypatch.setattr(txn_producer, "behavior_rng", FixedUniform(2, [float(multiplier), 1.0, 1.0]))
    amount, = txn_producer.plan_takeover_amounts(TAKEOVER, mean, 1)
    assert amount == BAND_HIGH + 1 and is_cents(amount)
    assert not txn_consumer.qualifies_structuring(SimpleNamespace(amount=amount))
    assert amount >= max(Decimal(str(TAKEOVER["min_amount"])), mean * Decimal(str(TAKEOVER["spike_multiplier"])))


def test_takeover_summary_baseline_mean_is_cents():
    """The derived baseline mean in the R-005 alert summary is shown at cent precision."""
    import rule_engine
    session = SimpleNamespace(
        baseline_mean=Decimal("108.572"), device_id="dev-1", country="DE", known_device_count=2,
        known_countries=["TR"], start_time=START,
    )
    baseline = SimpleNamespace(session=lambda account_id: session)
    transactions = [SimpleNamespace(amount=Decimal("500.00"), event_time=START)]
    summary = rule_engine.summarize_account_takeover(baseline, "acc", transactions)
    assert summary["baseline_mean_amount"] == "108.57"
