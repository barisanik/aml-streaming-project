from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

from scripts.detector.account_baseline import AccountBaseline


CONFIG = {"learning_txn_count": 5, "window_hours": 6}
START = datetime(2026, 6, 1, tzinfo=timezone.utc)
ACCOUNT = "account-1"


def transaction(transaction_id, *, amount="100.00", device="phone", country="TR", time=START, account=ACCOUNT):
    return SimpleNamespace(
        transaction_id=transaction_id, account_id=account, device_id=device,
        country=country, amount=Decimal(amount), event_time=time,
    )


@pytest.fixture
def baseline():
    return AccountBaseline(CONFIG)


def learn(baseline):
    for index in range(CONFIG["learning_txn_count"]):
        baseline.record(transaction(index))


def test_learning_uses_first_five_distinct_arrivals_and_takes_a_snapshot(baseline):
    initial = [
        transaction(index, amount=str(amount), device=f"device-{index}", country=country,
                    time=START - timedelta(hours=index))
        for index, (amount, country) in enumerate(zip([100, 50, 150, 200, 75], ["TR", "GB", "TR", "DE", "GB"]))
    ]
    for item in initial[:4]:
        baseline.record(item)
        baseline.record(item)
        assert baseline.session(ACCOUNT) is None
    baseline.record(initial[4])
    assert baseline.session(ACCOUNT) is None

    opening = transaction("opening", device="other", country="US")
    baseline.record(opening)
    session = baseline.session(ACCOUNT)
    baseline.record(initial[0])  # Learning replay at the same timestamp as the session start.
    assert session.transactions == [opening]
    assert session.baseline_mean == Decimal("115")
    assert session.known_device_count == 5
    assert session.known_countries == ["DE", "GB", "TR"]
    assert (session.device_id, session.country, session.start_time) == ("other", "US", START)


def test_single_signals_update_known_devices_and_countries(baseline):
    learn(baseline)
    inputs = [
        transaction("new-phone", device="replacement"),
        transaction("travel", device="replacement", country="JP"),
        transaction("new-phone-in-visited-country", device="third", country="JP"),
        transaction("known-device-abroad", device="third", country="GB"),
    ]
    for item in inputs:
        baseline.record(item)
        assert baseline.session(ACCOUNT) is None

    baseline.record(transaction("opening", device="other", country="US"))
    session = baseline.session(ACCOUNT)
    assert session.known_device_count == 3
    assert session.known_countries == ["GB", "JP", "TR"]


@pytest.mark.parametrize("device", [None, ""])
def test_missing_device_does_not_start_an_account_takeover(baseline, device):
    learn(baseline)
    baseline.record(transaction("atm-abroad", device=device, country="JP"))
    assert baseline.session(ACCOUNT) is None
    baseline.record(transaction("previously-visited", device="other", country="JP"))
    assert baseline.session(ACCOUNT) is None


def test_window_boundary_replay_and_late_events(baseline):
    learn(baseline)
    opening = transaction("opening", device="other", country="US")
    boundary = START + timedelta(hours=CONFIG["window_hours"])
    last = transaction("last", device="other", country="US", time=boundary)
    arrivals = [opening, opening, transaction("too-early", time=START - timedelta(seconds=1)), last, last]
    for item in arrivals:
        baseline.record(item)
    assert baseline.session(ACCOUNT).transactions == [opening, last]

    baseline.record(transaction("too-late", time=boundary + timedelta(microseconds=1)))
    baseline.record(opening)
    baseline.record(last)
    assert baseline.session(ACCOUNT) is None

    new = transaction("new-session", device="another", country="JP", time=boundary + timedelta(hours=1))
    baseline.record(new)
    assert baseline.session(ACCOUNT).transactions == [new]


def test_new_device_and_country_replace_active_session_without_reopening_on_replay(baseline):
    learn(baseline)
    first = transaction("first-opening", device="first-device", country="US")
    second_start = START + timedelta(hours=1)
    second = transaction("second-opening", device="second-device", country="JP", time=second_start)
    follow_up = transaction("follow-up", device="second-device", country="JP", time=second_start + timedelta(minutes=5))

    baseline.record(first)
    baseline.record(second)
    session = baseline.session(ACCOUNT)
    assert (session.device_id, session.country, session.start_time) == ("second-device", "JP", second_start)
    assert session.baseline_mean == Decimal("100.00")
    assert session.known_device_count == 2
    assert session.known_countries == ["TR", "US"]

    baseline.record(follow_up)
    baseline.record(first)
    baseline.record(second)
    assert baseline.session(ACCOUNT) is session
    assert session.transactions == [second, follow_up]


def test_accounts_learn_independently(baseline):
    learn(baseline)
    baseline.record(transaction("other", device="other", country="US", account="account-2"))
    baseline.record(transaction("other", device="other", country="US"))
    assert baseline.session(ACCOUNT) is not None
    assert baseline.session("account-2") is None
    assert baseline.session("unknown-account") is None
