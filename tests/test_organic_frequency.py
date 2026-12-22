"""Organic traffic draws accounts in proportion to their weekly_txn_frequency."""
import random
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import yaml

from scripts.simulator import txn_producer


ROOT = Path(__file__).resolve().parents[1]
START = datetime(2026, 6, 1, 12, tzinfo=timezone.utc)
FREQUENCIES = {"low": 3.0, "medium": 9.0, "high": 24.0, "dormant": 24.0}


@pytest.fixture
def emitted(monkeypatch):
    """Replace event creation so only the account selection runs. Returns the emitted account ids."""
    accounts = []
    monkeypatch.setattr(txn_producer, "create_transaction_event",
                        lambda time, profile, **kwargs: accounts.append(profile["account_id"]))
    monkeypatch.setattr(txn_producer, "random", random.Random(17))
    set_accounts(monkeypatch, FREQUENCIES, dormant=["dormant"])
    return accounts


def set_accounts(monkeypatch, frequencies, dormant=()):
    monkeypatch.setattr(txn_producer, "profiles", [
        {"account_id": name, "weekly_txn_frequency": frequency} for name, frequency in frequencies.items()
    ])
    monkeypatch.setattr(txn_producer, "dormant_pool", {name: timedelta(days=40) for name in dormant})


def emit(times):
    conn = MagicMock()
    for _ in range(times):
        txn_producer.produce_next_transaction(START, [], [], conn, allow_new_scenarios=False)


def test_accounts_are_drawn_in_proportion_to_frequency_and_dormant_never(emitted):
    draws = 20000
    emit(draws)
    counts = Counter(emitted)
    assert set(counts) == {"low", "medium", "high"}
    for name in counts:
        assert counts[name] / draws == pytest.approx(FREQUENCIES[name] / 36, abs=0.015)


def test_same_seed_gives_the_same_account_order(monkeypatch, emitted):
    emit(200)
    monkeypatch.setattr(txn_producer, "random", random.Random(17))
    emit(200)
    assert emitted[:200] == emitted[200:]


@pytest.mark.parametrize("frequencies, dormant", [
    ({}, []),
    ({"a": 5.0, "b": 7.0}, ["a", "b"]),
    ({"a": 5.0, "never": 0.0}, ["a"]),
])
def test_nothing_is_emitted_when_no_account_is_eligible(monkeypatch, emitted, frequencies, dormant):
    set_accounts(monkeypatch, frequencies, dormant)
    emit(20)
    assert emitted == []


def test_reactivated_account_becomes_selectable(monkeypatch, emitted):
    emit(500)
    assert "dormant" not in emitted
    txn_producer.dormant_pool.pop("dormant")
    emit(500)
    assert "dormant" in emitted


def test_weights_follow_a_replaced_or_extended_profile_list(monkeypatch, emitted):
    emit(1)
    set_accounts(monkeypatch, {"first": 1.0, "second": 0.0, "third": 0.0, "fourth": 0.0})    # same length as before
    emitted.clear()
    emit(50)
    assert set(emitted) == {"first"}
    txn_producer.profiles.append({"account_id": "added", "weekly_txn_frequency": 9.0})
    emit(50)
    assert set(emitted) == {"first", "added"}


def test_weights_are_built_once_per_profile_list(emitted):
    emit(1)
    weights = txn_producer.organic_cum_weights()
    emit(50)
    assert txn_producer.organic_cum_weights() is weights


def test_profile_count_matches_the_target_daily_volume():
    """Too few accounts for the volume would push organic traffic over the R-002 count again."""
    config = yaml.safe_load((ROOT / "configs" / "profile_config.yml").read_text(encoding="utf-8"))
    weights = config["income_segment_weights"]
    mean_frequency = sum(
        weight * sum(config["income_segments"][name]["weekly_txn_frequency_range"]) / 2
        for name, weight in weights.items()
    ) / sum(weights.values())
    expected_per_day = config["num_profiles"] * mean_frequency / 7
    target = txn_producer.config["volume"]["target_transactions_per_simulated_day"]
    assert expected_per_day == pytest.approx(target, rel=0.15)
