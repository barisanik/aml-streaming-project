from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from scripts.detector.account_history import AccountHistory


START = datetime(2026, 1, 1, tzinfo=timezone.utc)
MIN_GAP = timedelta(days=30)
WINDOW = timedelta(hours=24)


@pytest.fixture
def history():
    return AccountHistory({"min_dormant_days": 30, "window_hours": 24})


def transaction(transaction_id, event_time, account_id="account-1"):
    return SimpleNamespace(
        transaction_id=transaction_id,
        account_id=account_id,
        event_time=event_time,
    )


def test_first_transaction_establishes_activity_without_reactivation(history):
    assert history.reactivation("account-1") is None
    history.record(transaction("first", START))
    assert history.reactivation("account-1") is None


@pytest.mark.parametrize("gap, opened", [
    (MIN_GAP - timedelta(microseconds=1), False),
    (MIN_GAP, True),
])
def test_dormancy_boundary(history, gap, opened):
    history.record(transaction("previous", START))
    incoming = transaction("incoming", START + gap)
    history.record(incoming)

    state = history.reactivation("account-1")
    if opened:
        assert state.previous_activity_time == START
        assert state.start_time == incoming.event_time
        assert state.gap == gap
        assert state.transactions == [incoming]
    else:
        assert state is None


def test_reactivation_expires_after_inclusive_window_boundary(history):
    reactivation_time = START + MIN_GAP
    history.record(transaction("previous", START))
    history.record(transaction("start", reactivation_time))
    boundary = transaction("boundary", reactivation_time + WINDOW)
    history.record(boundary)
    assert history.reactivation("account-1").transactions[-1] == boundary

    history.record(transaction("expired", boundary.event_time + timedelta(microseconds=1)))
    assert history.reactivation("account-1") is None
    history.record(boundary)
    assert history.reactivation("account-1") is None


def test_replays_are_excluded_and_late_window_events_keep_arrival_order(history):
    previous = transaction("previous", START)
    initial = transaction("start", START + MIN_GAP)
    later = transaction("later", initial.event_time + timedelta(minutes=20))
    late = transaction("late", initial.event_time + timedelta(minutes=10))

    for item in [previous, initial, later, initial, previous, late, later]:
        history.record(item)

    assert history.reactivation("account-1").transactions == [initial, later, late]


def test_late_events_do_not_move_last_event_time_back(history):
    history.record(transaction("previous", START))
    history.record(transaction("late", START - timedelta(days=2)))
    almost_dormant = START + MIN_GAP - timedelta(days=1)
    history.record(transaction("almost-dormant", almost_dormant))
    assert history.reactivation("account-1") is None

    history.record(transaction("dormant", almost_dormant + MIN_GAP))
    assert history.reactivation("account-1").previous_activity_time == almost_dormant


def test_accounts_are_isolated_and_a_new_gap_starts_a_new_reactivation(history):
    history.record(transaction("previous", START))
    history.record(transaction("other", START + MIN_GAP, account_id="account-2"))
    first_activation = transaction("first-activation", START + MIN_GAP)
    history.record(first_activation)
    assert history.reactivation("account-1").transactions == [first_activation]
    assert history.reactivation("account-2") is None

    second_activation = transaction("second-activation", START + 2 * MIN_GAP)
    history.record(second_activation)
    state = history.reactivation("account-1")
    assert state.previous_activity_time == first_activation.event_time
    assert state.transactions == [second_activation]
    assert history.reactivation("account-2") is None
