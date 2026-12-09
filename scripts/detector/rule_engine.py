""" /scripts/detector/rule_engine.py
# ============================================================
#   Script: Rule Engine
# ============================================================
#   Purpose: 
#       Analyzes and detects aml and fraud related transactions.
#
#   Logic:
#    - 
#
#   Usage:
#    - Called by txn_consumer.py, not useable directly.
"""

from datetime import timedelta
from decimal import Decimal
from pathlib import Path

import yaml

from schemas import to_cents

def load_config(path: Path) -> dict:
    """Loads yaml files specificly."""
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)

## PATHS
# Project Path
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent

# Config Paths
SCN_CONFIG_PATH = PROJECT_ROOT / "configs" / "scenario_config.yml"

scenario = load_config(SCN_CONFIG_PATH)
scenario_types = scenario["scenario_types"]

# Loading limit and transaction count data from scenario_config.yml
# Structuring
band_low_pct = scenario_types["structuring"]["band_low_pct"]
band_high_pct = scenario_types["structuring"]["band_high_pct"]
structuring_threshold = scenario_types["structuring"]["threshold"]
structuring_limit_max = structuring_threshold * band_high_pct
structuring_limit_min = structuring_threshold * band_low_pct
structuring_min_count = scenario_types["structuring"]["min_count"]
structuring_sum_multiplier = scenario_types["structuring"]["sum_multiplier"]

# Smurfing
smurfing_limit_max = scenario_types["smurfing"]["max_amount"]
smurfing_limit_min = scenario_types["smurfing"]["min_amount"]
smurfing_min_count = scenario_types["smurfing"]["min_count"]

# Mule fan-in
mule_fan_in_limit_max = scenario_types["mule_fan_in"]["max_amount"]
mule_fan_in_limit_min = scenario_types["mule_fan_in"]["min_amount"]
mule_fan_in_min_count = scenario_types["mule_fan_in"]["min_count"]
mule_fan_in_min_distinct_counterparties = scenario_types["mule_fan_in"]["min_distinct_counterparties"]
mule_fan_in_min_total_amount = scenario_types["mule_fan_in"]["min_total_amount"]

# Dormant activation
dormant_activation = scenario_types["dormant_activation"]
dormant_activation_min_amount = Decimal(str(dormant_activation["min_amount"]))
dormant_activation_max_amount = Decimal(str(dormant_activation["max_amount"]))
dormant_activation_min_total = Decimal(str(dormant_activation["min_total_amount"]))

# Account takeover
account_takeover = scenario_types["account_takeover"]
account_takeover_min_amount = Decimal(str(account_takeover["min_amount"]))
account_takeover_spike_multiplier = Decimal(str(account_takeover["spike_multiplier"]))

## QUALIFYING TRANSACTIONS
# A transaction qualifies for a rule when the rule counts it in its window.
# The consumer raises an alert only when the incoming transaction itself qualifies,
# so unrelated activity on a flagged account does not produce repeated alerts.

def qualifies_structuring(transaction):
    """Cash amount just under the reporting threshold."""
    return structuring_limit_min <= transaction.amount <= structuring_limit_max

def qualifies_smurfing(transaction):
    """Small outgoing transfer."""
    return (
        transaction.txn_type.value == scenario_types["smurfing"]["forced_txn_type"]
        and smurfing_limit_min <= transaction.amount <= smurfing_limit_max
    )

def qualifies_mule_fan_in(transaction):
    """Incoming transfer in the mule amount range."""
    return (
        transaction.txn_type.value == scenario_types["mule_fan_in"]["forced_txn_type"]
        and mule_fan_in_limit_min <= transaction.amount <= mule_fan_in_limit_max
    )

def qualifies_dormant_activation(transaction):
    """Outgoing transfer in the dormant activation amount range."""
    return (
        transaction.txn_type.value == dormant_activation["forced_txn_type"]
        and dormant_activation_min_amount <= transaction.amount <= dormant_activation_max_amount
    )

def qualifies_account_takeover(transaction, session):
    """High outgoing transfer from the device that opened the session."""
    return (
        transaction.txn_type == account_takeover["forced_txn_type"]
        and transaction.device_id == session.device_id
        and transaction.amount >= max(
            account_takeover_min_amount,
            account_takeover_spike_multiplier * session.baseline_mean,
        )
    )

def check_structuring(window_state, account_id):
    """Checks if an account's structuring window triggers the rule."""

    account_txn_list = window_state.windows["structuring"][account_id]
    filtered_transactions = []
    total_amount = 0

    for transaction in account_txn_list:
        if qualifies_structuring(transaction):
            filtered_transactions.append(transaction)
            total_amount += transaction.amount

    is_triggered = len(filtered_transactions) >= structuring_min_count and total_amount >= structuring_threshold * structuring_sum_multiplier

    return (
        (is_triggered),
        (filtered_transactions)
    )

def check_smurfing(window_state, account_id):
    """Check small outgoing transfers in an account's smurfing window."""

    account_txn_list = window_state.windows["smurfing"][account_id]
    filtered_transactions = []
    for transaction in account_txn_list:
        if qualifies_smurfing(transaction):
            filtered_transactions.append(transaction)

    is_triggered = len(filtered_transactions) >= smurfing_min_count

    return (
        (is_triggered),
        (filtered_transactions)
    )


def check_mule_fan_in(window_state, account_id):
    """Check for many distinct sources transferring into one account."""

    account_txn_list = window_state.windows["mule_fan_in"].get(account_id, [])
    filtered_transactions = [
        transaction
        for transaction in account_txn_list
        if qualifies_mule_fan_in(transaction)
    ]
    total_amount = sum((transaction.amount for transaction in filtered_transactions), start=0)
    distinct_counterparties = {
        transaction.counterparty_id for transaction in filtered_transactions
    }
    is_triggered = (
        len(filtered_transactions) >= mule_fan_in_min_count
        and len(distinct_counterparties) >= mule_fan_in_min_distinct_counterparties
        and total_amount >= mule_fan_in_min_total_amount
    )

    return is_triggered, filtered_transactions


def summarize_mule_fan_in(transactions):
    """Build a JSON-serializable explainability summary for an R-003 alert."""

    total_amount = sum((transaction.amount for transaction in transactions), start=0)
    return {
        "qualifying_transaction_count": len(transactions),
        "distinct_counterparty_count": len(
            {transaction.counterparty_id for transaction in transactions}
        ),
        "total_amount": str(total_amount),
        "window_start": min(transaction.event_time for transaction in transactions).isoformat(),
        "window_end": max(transaction.event_time for transaction in transactions).isoformat(),
        "thresholds": {
            "min_amount": mule_fan_in_limit_min,
            "max_amount": mule_fan_in_limit_max,
            "min_count": mule_fan_in_min_count,
            "min_distinct_counterparties": mule_fan_in_min_distinct_counterparties,
            "min_total_amount": mule_fan_in_min_total_amount,
        },
    }


def check_dormant_activation(account_history, account_id):
    """Check outgoing transfers after an inactivity gap."""
    reactivation = account_history.reactivation(account_id)
    if reactivation is None:
        return False, []

    filtered_transactions = [
        transaction
        for transaction in reactivation.transactions
        if qualifies_dormant_activation(transaction)
    ]
    total_amount = sum((transaction.amount for transaction in filtered_transactions), start=0)
    is_triggered = (
        len(filtered_transactions) >= dormant_activation["min_count"]
        and total_amount >= dormant_activation_min_total
    )
    return is_triggered, filtered_transactions


def summarize_dormant_activation(account_history, account_id, transactions):
    """Build a JSON-serializable summary of a triggered reactivation."""
    reactivation = account_history.reactivation(account_id)
    return {
        "qualifying_transaction_count": len(transactions),
        "total_amount": str(sum((transaction.amount for transaction in transactions), start=0)),
        "previous_activity_time": reactivation.previous_activity_time.isoformat(),
        "reactivation_start": reactivation.start_time.isoformat(),
        "dormant_days": reactivation.gap / timedelta(days=1),
        "window_start": min(transaction.event_time for transaction in transactions).isoformat(),
        "window_end": max(transaction.event_time for transaction in transactions).isoformat(),
        "thresholds": {
            key: dormant_activation[key]
            for key in ("min_dormant_days", "min_amount", "max_amount", "min_count", "min_total_amount")
        },
    }


def check_account_takeover(account_baseline, account_id):
    """Check for a series of high transfers in an open takeover session."""
    session = account_baseline.session(account_id)
    if session is None:
        return False, []

    filtered_transactions = [
        transaction for transaction in session.transactions
        if qualifies_account_takeover(transaction, session)
    ]
    return len(filtered_transactions) >= account_takeover["min_count"], filtered_transactions


def summarize_account_takeover(account_baseline, account_id, transactions):
    """Build a JSON-serializable summary of a triggered takeover session."""
    session = account_baseline.session(account_id)
    return {
        "qualifying_transaction_count": len(transactions),
        "total_amount": str(sum(transaction.amount for transaction in transactions)),
        "baseline_mean_amount": str(to_cents(session.baseline_mean)),  # derived mean, shown at cent precision
        "new_device_id": session.device_id,
        "new_country": session.country,
        "known_device_count": session.known_device_count,
        "known_countries": session.known_countries,
        "session_start": session.start_time.isoformat(),
        "window_start": min(transaction.event_time for transaction in transactions).isoformat(),
        "window_end": max(transaction.event_time for transaction in transactions).isoformat(),
        "thresholds": {
            key: account_takeover[key]
            for key in ("learning_txn_count", "spike_multiplier", "min_amount", "min_count")
        },
    }
