import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import MagicMock, patch

import pytest

from scripts.simulator import txn_consumer


CONFIG = txn_consumer.account_takeover_config
START = datetime(2026, 6, 1, tzinfo=timezone.utc)
ACCOUNT = "account-1"


def transaction(transaction_id, amount="1500.00", *, device="takeover", country="US",
                txn_type="transfer_out", minutes=0):
    return txn_consumer.Transaction(
        transaction_id=str(transaction_id), account_id=ACCOUNT, counterparty_id="account-2",
        amount=amount, currency="EUR", txn_type=txn_type, channel="mobile",
        city="City", country=country, event_time=START + timedelta(minutes=minutes),
        produced_at=START, device_id=device,
    )


def learning(amount):
    return [
        transaction(index, amount, device="phone" if index % 2 else "web",
                    country="TR" if index % 2 else "GB", minutes=index - 60)
        for index in range(CONFIG["learning_txn_count"])
    ]


def record(transactions):
    baseline = txn_consumer.AccountBaseline(CONFIG)
    for item in transactions:
        baseline.record(item)
    return baseline


@pytest.mark.parametrize("mean, amount, device, txn_type, qualifies", [
    ("100.00", "1500.00", "takeover", "transfer_out", True),
    ("100.00", "1499.99", "takeover", "transfer_out", False),
    ("500.00", "2500.00", "takeover", "transfer_out", True),
    ("500.00", "2499.99", "takeover", "transfer_out", False),
    ("100.00", "1500.00", "other", "transfer_out", False),
    ("100.00", "1500.00", "takeover", "transfer_in", False),
])
def test_qualifies_only_for_the_session_device_type_and_amount(mean, amount, device, txn_type, qualifies):
    baseline = record([*learning(mean), transaction("opening")])
    candidate = transaction("candidate", amount, device=device, txn_type=txn_type)
    assert txn_consumer.qualifies_account_takeover(candidate, baseline.session(ACCOUNT)) is qualifies


def test_rule_counts_only_qualifying_session_transactions():
    baseline = record(learning("100.00"))
    assert txn_consumer.check_account_takeover(baseline, ACCOUNT) == (False, [])
    first = transaction("first")
    baseline.record(first)
    baseline.record(transaction("small", "1499.99", minutes=5))
    baseline.record(transaction("another-device", device="phone", minutes=6))
    baseline.record(transaction("payment", txn_type="card_payment", minutes=7))
    assert txn_consumer.check_account_takeover(baseline, ACCOUNT) == (False, [first])
    second = transaction("second", minutes=10)
    baseline.record(second)
    assert txn_consumer.check_account_takeover(baseline, ACCOUNT) == (True, [first, second])


def test_summary_reports_the_session_and_qualifying_event_times():
    opening = transaction("opening", txn_type="card_payment")
    later = transaction("later", minutes=20)
    earlier = transaction("earlier", minutes=5)
    baseline = record([*learning("100.00"), opening, later, earlier])
    triggered, qualifying = txn_consumer.check_account_takeover(baseline, ACCOUNT)
    assert triggered and qualifying == [later, earlier]

    summary = txn_consumer.summarize_account_takeover(baseline, ACCOUNT, qualifying)
    assert json.loads(json.dumps(summary)) == {
        "qualifying_transaction_count": 2,
        "total_amount": "3000.00",
        "baseline_mean_amount": "100.00",
        "new_device_id": "takeover",
        "new_country": "US",
        "known_device_count": 2,
        "known_countries": ["GB", "TR"],
        "session_start": START.isoformat(),
        "window_start": earlier.event_time.isoformat(),
        "window_end": later.event_time.isoformat(),
        "thresholds": {"learning_txn_count": 5, "spike_multiplier": 5, "min_amount": 1500, "min_count": 2},
    }


def test_consumer_writes_then_publishes_each_qualifying_alert_above_minimum():
    baseline = txn_consumer.AccountBaseline(CONFIG)
    history = txn_consumer.AccountHistory(txn_consumer.dormant_activation_config)
    window = txn_consumer.WindowState(txn_consumer.window_config)
    series = [transaction(f"transfer-{index}", minutes=index * 10) for index in range(3)]
    noise = transaction("noise", device="phone", country="TR", minutes=15)
    calls = MagicMock()
    producer = MagicMock()
    conn = MagicMock()
    calls.attach_mock(producer.produce, "publish")
    with patch.object(txn_consumer, "execute_values", calls.db_write):
        alerts = [
            txn_consumer.evaluate_transaction(conn, window, history, baseline, producer, "alerts", item)
            for item in [*learning("100.00"), *series[:2], noise, series[2]]
        ]

    assert [len(result) for result in alerts] == [0, 0, 0, 0, 0, 0, 1, 0, 1]
    assert [call[0] for call in calls.mock_calls] == ["db_write", "publish"] * 2
    for count, (db_call, publish_call) in enumerate(zip(calls.db_write.call_args_list, calls.publish.call_args_list), start=2):
        row = db_call.args[2][0]
        alert = json.loads(publish_call.kwargs["value"])
        assert (alert["rule_id"], alert["rule_name"], alert["severity"]) == ("R-005", "account_takeover", "high")
        assert alert["alert_id"] == row[0]
        assert alert["transaction_id"] == series[count - 1].transaction_id
        assert alert["window_summary"] == row[6].adapted
        assert [item["transaction_id"] for item in alert["window_summary"]["transactions"]] == [
            item.transaction_id for item in series[:count]
        ]
        metrics = alert["window_summary"]["metrics"]
        assert metrics["qualifying_transaction_count"] == count
        assert Decimal(metrics["total_amount"]) == Decimal("1500.00") * count
        assert (metrics["new_device_id"], metrics["new_country"]) == ("takeover", "US")
