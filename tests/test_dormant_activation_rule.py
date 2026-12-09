import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts" / "simulator"))

import txn_consumer
from txn_consumer import (
    AccountHistory,
    Transaction,
    check_dormant_activation,
    qualifies_dormant_activation,
    summarize_dormant_activation,
)


CONFIG = txn_consumer.scenario_config["dormant_activation"]
START = datetime(2026, 2, 1, tzinfo=timezone.utc)
PREVIOUS = START - timedelta(days=31, hours=12)
ACCOUNT_ID = "account-1"


def transaction(transaction_id, event_time, amount="4000.00", txn_type="transfer_out"):
    return Transaction(
        transaction_id=str(transaction_id),
        account_id=ACCOUNT_ID,
        counterparty_id="account-2",
        amount=amount,
        currency="TRY",
        txn_type=txn_type,
        channel="mobile",
        city="Istanbul",
        country="TR",
        event_time=event_time,
        produced_at=START,
    )


def transfer_series(amounts):
    return [
        transaction(index, START + timedelta(minutes=10 * index), amount)
        for index, amount in enumerate(amounts)
    ]


def record_reactivation(transfers):
    history = AccountHistory(CONFIG)
    history.record(transaction("previous", PREVIOUS))
    for transfer in transfers:
        history.record(transfer)
    return history


@pytest.mark.parametrize("amounts, triggered", [
    (["2000.00", "3000.00", "5000.00"], True),
    (["6000.00", "6000.00"], False),
    (["2000.00", "3000.00", "4999.99"], False),
])
def test_rule_requires_both_count_and_total(amounts, triggered):
    transfers = transfer_series(amounts)
    assert check_dormant_activation(record_reactivation(transfers), ACCOUNT_ID) == (triggered, transfers)


@pytest.mark.parametrize("amount, txn_type, qualifies", [
    ("1999.99", "transfer_out", False),
    ("2000.00", "transfer_out", True),
    ("8000.00", "transfer_out", True),
    ("8000.01", "transfer_out", False),
    ("5000.00", "transfer_in", False),
])
def test_qualifies_only_outgoing_transfers_in_the_inclusive_range(amount, txn_type, qualifies):
    assert qualifies_dormant_activation(transaction("txn", START, amount, txn_type)) is qualifies


def test_rule_returns_no_transactions_without_open_reactivation():
    history = AccountHistory(CONFIG)
    history.record(transaction("only-activity", START))
    assert check_dormant_activation(history, ACCOUNT_ID) == (False, [])


def test_summary_uses_qualifying_transaction_range_and_all_thresholds():
    noise = transaction("reactivating-payment", START, "5000.00", "card_payment")
    transfers = transfer_series(["2000.00", "3000.00", "5000.00", "5000.00"])[1:]
    history = record_reactivation([noise, transfers[0], transfers[2], transfers[1]])
    triggered, qualifying = check_dormant_activation(history, ACCOUNT_ID)
    assert triggered
    assert qualifying == [transfers[0], transfers[2], transfers[1]]
    summary = summarize_dormant_activation(history, ACCOUNT_ID, qualifying)

    assert json.loads(json.dumps(summary)) == {
        "qualifying_transaction_count": 3,
        "total_amount": "13000.00",
        "previous_activity_time": PREVIOUS.isoformat(),
        "reactivation_start": START.isoformat(),
        "dormant_days": 31.5,
        "window_start": transfers[0].event_time.isoformat(),
        "window_end": transfers[2].event_time.isoformat(),
        "thresholds": {
            "min_dormant_days": 30,
            "min_amount": 2000,
            "max_amount": 8000,
            "min_count": 3,
            "min_total_amount": 10000,
        },
    }


def test_consumer_persists_qualified_alerts_before_publishing():
    history = AccountHistory(CONFIG)
    baseline = txn_consumer.AccountBaseline(txn_consumer.account_takeover_config)
    window = txn_consumer.WindowState(txn_consumer.window_config)
    previous = transaction("previous", PREVIOUS)
    transfers = transfer_series(["4000.00"] * 5)
    noise = transaction("payment", transfers[3].event_time, "4000.00", "card_payment")
    transactions = [previous, *transfers[:3], noise, *transfers[3:]]
    calls = MagicMock()
    producer = MagicMock()
    calls.attach_mock(producer.produce, "publish")
    conn = MagicMock()

    with patch.object(txn_consumer, "execute_values", calls.db_write):
        alerts_by_transaction = [
            txn_consumer.evaluate_transaction(conn, window, history, baseline, producer, "alerts", item)
            for item in transactions
        ]

    assert [len(alerts) for alerts in alerts_by_transaction] == [0, 0, 0, 1, 0, 1, 1]
    assert [call[0] for call in calls.mock_calls] == ["db_write", "publish"] * 3
    for index, (db_call, publish_call) in enumerate(zip(calls.db_write.call_args_list, producer.produce.call_args_list), start=3):
        row = db_call.args[2][0]
        payload = json.loads(publish_call.kwargs["value"])
        assert payload["alert_id"] == row[0]
        assert payload["transaction_id"] == transfers[index - 1].transaction_id
        assert (payload["rule_id"], payload["rule_name"], payload["severity"]) == ("R-004", "dormant_activation", "high")
        assert payload["window_summary"] == row[6].adapted
        assert payload["window_summary"]["metrics"]["qualifying_transaction_count"] == index
        assert [item["transaction_id"] for item in payload["window_summary"]["transactions"]] == [
            transfer.transaction_id for transfer in transfers[:index]
        ]
