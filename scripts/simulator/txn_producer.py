""" /scripts/simulator/txn_producer.py
# ============================================================
#   Script: Transaction Producer
# ============================================================
#   Purpose: 
#       Generate randomized transactions with realistic distribution for the AML/Fraud simulator.
#
#   Logic:
#    - Creates randomized transactions with random users with following rules:
#       - Maximum 50.000 transactions per day can be created.
#       - Transaction channel probability differs according to time band of day (morning, afternoon, evening, night).
#       - Transaction distribution over time is defined by sinusoidal hourly intensity multiplier. (Peak hour = 14, trough hour = 3)
#
#   Usage:
#    - Change directory to project root
#    - Run following command: "python scripts/simulator/txn_producer.py"
"""

import sys
import os
from pathlib import Path

import json
import yaml

import random
from faker import Faker
import uuid

from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
import time
from itertools import accumulate

import numpy as np

from pydantic import ValidationError
import logging
from dotenv import load_dotenv
import confluent_kafka
import psycopg2

load_dotenv()

### Initial parameters ###

## PATHS
# Project Path
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
LOG_DIR = PROJECT_ROOT / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)      # create logs folder if it does not exist yet

# Config Paths
CONFIG_PATH = Path(__file__).resolve().parent.parent.parent / "configs" / "producer_config.yml"
SCN_CONFIG_PATH = Path(__file__).resolve().parent.parent.parent / "configs" / "scenario_config.yml"
PROFILES_PATH = Path(__file__).resolve().parent.parent / "simulator" / "profiles.json"
SHARED_DIR = PROJECT_ROOT / "shared"

sys.path.insert(0, str(SHARED_DIR))
from schemas import Channel, ScenarioType, Transaction, TxnType, profile_device_id, to_cents

DORMANT_ACTIVATION = ScenarioType.DORMANT_ACTIVATION.value
ACCOUNT_TAKEOVER = ScenarioType.ACCOUNT_TAKEOVER.value

# Logging parameters
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.StreamHandler(),                                                    # enables visibility on console
        logging.FileHandler(LOG_DIR / "txn_producer.log", encoding="utf-8"),        # enables recording on a file
    ],
)

# Reads profile_config.yml.
def load_config(path: Path) -> dict:
    """Loads yaml files specificly."""
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)

def load_profiles(path: Path) -> list[dict]:
    """Load profiles and derive devices for profiles generated before device fields existed."""
    with open(path, "r", encoding="utf-8") as f:
        loaded_profiles = json.load(f)
    for profile in loaded_profiles:
        for channel in (Channel.MOBILE.value, Channel.WEB.value):
            field = f"{channel}_device_id"
            if field not in profile:
                profile[field] = profile_device_id(profile["account_id"], channel)
    return loaded_profiles

def build_dormant_pool(profiles, min_dormant_days):
    """Return inactivity gaps keyed by account, relative to the newest profile activity."""
    activity_times = {}
    for profile in profiles:
        if profile.get("last_activity_at"):
            event_time = datetime.fromisoformat(profile["last_activity_at"])
            if event_time.tzinfo is None:
                event_time = event_time.replace(tzinfo=timezone.utc)
            activity_times[profile["account_id"]] = event_time
    if not activity_times:
        return {}

    reference_time = max(activity_times.values())
    min_gap = timedelta(days=min_dormant_days)
    return {
        account_id: reference_time - event_time
        for account_id, event_time in activity_times.items()
        if reference_time - event_time > min_gap
    }

def load_transaction_type_channels(producer_config: dict) -> dict[str, tuple[str, ...]]:
    """Validate the txn_type -> allowed channels mapping and return it in Channel enum order."""
    mapping = producer_config.get("transaction_type_channels")
    if not isinstance(mapping, dict):
        raise ValueError("transaction_type_channels must be a mapping of txn_type to channel lists")
    txn_types = [t.value for t in TxnType]
    channel_order = [c.value for c in Channel]
    missing = [t for t in txn_types if t not in mapping]
    unknown = [t for t in mapping if t not in txn_types]
    if missing or unknown:
        raise ValueError(f"transaction_type_channels must cover every TxnType | missing={missing} unknown={unknown}")
    allowed = {}
    for txn_type in txn_types:
        channels = mapping[txn_type]
        if not isinstance(channels, list) or not channels:
            raise ValueError(f"transaction_type_channels[{txn_type}] must be a non-empty list")
        invalid = [c for c in channels if c not in channel_order]
        if invalid:
            raise ValueError(f"transaction_type_channels[{txn_type}] has invalid channels: {invalid}")
        allowed[txn_type] = tuple(c for c in channel_order if c in channels)
    return allowed

## CONFIGS
config = load_config(CONFIG_PATH)
scenario = load_config(SCN_CONFIG_PATH)
transaction_type_channels = load_transaction_type_channels(config)
TAKEOVER_CHANNELS = (Channel.MOBILE.value, Channel.WEB.value)
_takeover_txn_type = scenario["scenario_types"][ACCOUNT_TAKEOVER]["forced_txn_type"]
if not set(TAKEOVER_CHANNELS) <= set(transaction_type_channels[_takeover_txn_type]):
    raise ValueError(f"transaction_type_channels[{_takeover_txn_type}] must allow mobile and web for account takeover")
scenario_types = scenario["scenario_types"]
max_active_scenarios = scenario["max_active_scenarios"]
profiles = load_profiles(PROFILES_PATH)
dormant_pool = build_dormant_pool(
    profiles, scenario["scenario_types"][DORMANT_ACTIVATION]["min_dormant_days"]
)
ever_dormant = set(dormant_pool)

current_mobile_device: dict[str, str] = {}
visited_countries: dict[str, set[str]] = {
    profile["account_id"]: {profile["home_country"]} for profile in profiles
}
account_baselines: dict[str, dict] = {}
account_devices: dict[str, set[str]] = {}
organic_weights: tuple[list[dict], list[float]] | None = None    # (profiles list, its cumulative weights)

## SEED
# Set seed for reproducability.
seed = config["reproducibility"]["seed"]
behavior_rng = random.Random(seed + 1)
random.seed(seed)
np.random.seed(seed)
Faker.seed(seed)

## Faker
fake = Faker()

## Time Parameters
time_compression_factor = config["time_model"]["time_compression_factor"]
simulation_start_time = datetime.fromisoformat(config["time_model"]["simulation_start"])

## Transaction Distribution Parameters
txn_distribution_type = config["hourly_intensity_multiplier"]["type"]
peak_transaction_hour = config["hourly_intensity_multiplier"]["peak_hour"]
trough_transaction_hour = config["hourly_intensity_multiplier"]["trough_hour"]
amplitude = config["hourly_intensity_multiplier"]["amplitude"]
baseline = config["hourly_intensity_multiplier"]["baseline"]
daily_transaction_limit = config["volume"]["target_transactions_per_simulated_day"]
simulation_days = config["volume"]["simulation_days"]
base_rate_per_second = config["arrival_process"]["base_rate_per_second"]    # average wait time between transactions for exponential distribution

## Kafka Producer
producer = None

## FUNCTIONS

def get_time_band(time):
    """Classify time band with simulation hour to select channel."""
    time_band = ""
    if time.hour >= 7 and time.hour < 13:
        time_band = "morning"
    elif time.hour >= 13 and time.hour < 19:
        time_band = "afternoon"
    elif (time.hour >= 19 and time.hour <= 23) or (time.hour >= 0 and time.hour < 1):
        time_band = "evening"
    else:
        time_band = "night"
    return time_band

def create_wait_time(rate, time):
    """Generate gaps between transactions."""
    current_time = time.hour / 24 * 2 * np.pi
    peak_hour_time = peak_transaction_hour / 24 * 2 * np.pi

    current_multiplier = baseline + amplitude * np.cos(current_time - peak_hour_time)
    effective_rate = rate * current_multiplier

    scale = 1/effective_rate
    return np.random.exponential(scale)

def delivery_callback(err, msg):
    if err is not None:
        logging.error(f"Delivery failed | error={err} | key={msg.key()}")

def write_answer_key(cur, transaction_id, scenario_id, scenario_type, injected_at):
    """Writes transactions which belongs to a scenario to PostgreSQL's public.answer_key table."""
    sql = """
        INSERT INTO public.answer_key (transaction_id, scenario_id, scenario_type, injected_at)
        VALUES (%s, %s, %s, %s)
    """
    cur.execute(sql, (str(transaction_id), scenario_id, scenario_type, injected_at))

def new_device_id(profile):
    account_id = profile["account_id"]
    known = account_devices.get(account_id, set()) | {
        profile["mobile_device_id"], profile["web_device_id"], current_mobile_device.get(account_id),
    }
    while True:
        device_id = f"DEV-{behavior_rng.getrandbits(64):016x}"
        if device_id not in known:
            return device_id


def unvisited_locations(profile):
    visited = visited_countries.get(profile["account_id"], {profile["home_country"]})
    return [
        location for location in config["account_behavior"]["foreign_locations"]
        if location["country"] not in visited
    ]


def baseline_mean(account_baseline):
    amounts = account_baseline["amounts"]
    return sum(amounts) / len(amounts)


def eligible_takeover_victim(profile, rules):
    account_id = profile["account_id"]
    account_baseline = account_baselines.get(account_id)
    return (
        account_id not in ever_dormant
        and account_baseline is not None
        and account_baseline["count"] >= rules["learning_txn_count"]
        and baseline_mean(account_baseline) * Decimal(str(rules["amount_multiplier"]["min"]))
        <= Decimal(str(rules["max_amount"]))
        and bool(unvisited_locations(profile))
    )


def bounded_cents(amount, low, high):
    """Round a drawn amount to cents without leaving [low, high]."""
    low = to_cents(low, rounding=ROUND_CEILING)
    high = to_cents(high, rounding=ROUND_FLOOR)
    if low > high:
        raise ValueError(f"Amount bounds hold no cent value | low={low} high={high}")
    return min(max(to_cents(amount), low), high)


def plan_takeover_amounts(rules, mean, series_length):
    min_amount = Decimal(str(rules["min_amount"]))
    floor = max(min_amount, mean * Decimal(str(rules["spike_multiplier"])))
    floor = to_cents(floor, rounding=ROUND_CEILING)
    cap = to_cents(rules["max_amount"], rounding=ROUND_FLOOR)
    if floor > cap:
        raise ValueError("Account takeover amount bounds cannot meet min_amount and spike_multiplier")

    structuring = scenario_types["structuring"]
    threshold = Decimal(str(structuring["threshold"]))
    band_low = threshold * Decimal(str(structuring["band_low_pct"]))
    band_high = threshold * Decimal(str(structuring["band_high_pct"]))
    multiplier = rules["amount_multiplier"]

    amounts = []
    for _ in range(series_length):
        amount = max(
            mean * Decimal(str(behavior_rng.uniform(multiplier["min"], multiplier["max"]))),
            min_amount * Decimal(str(behavior_rng.uniform(1.0, 1.5))),
        )
        amount = max(floor, to_cents(amount))
        if band_low <= amount <= band_high:
            amount = band_high + Decimal(str(behavior_rng.uniform(1, 500)))
        amount = min(to_cents(amount), cap)
        if band_low <= amount <= band_high:
            raise ValueError("Account takeover max_amount cannot avoid the structuring band")
        amounts.append(amount)
    return amounts


def create_scenario(current_sim_time, customer_profile, scenario_type):
    """Create scenario with details using random function and scenario config."""
    scenario_id = str(uuid.uuid4())
    scenario_name = scenario_type["name"]
    is_takeover = scenario_name == ACCOUNT_TAKEOVER
    rng = behavior_rng if is_takeover else random
    series_length = rng.randint(scenario_type["series_length"]["min"], scenario_type["series_length"]["max"])
    if is_takeover and series_length < scenario_type["min_count"]:
        raise ValueError("Account takeover series_length must be at least min_count")
    if scenario_name == DORMANT_ACTIVATION and series_length < scenario_type["min_count"]:
        raise ValueError("Dormant activation series_length must be at least min_count")

    gap_min = scenario_type["inter_transaction_gap_minutes"]["min"]
    gap_max = scenario_type["inter_transaction_gap_minutes"]["max"]
    window_hours = scenario_type["window_hours"]
    window_limit = current_sim_time + timedelta(hours=window_hours)
    forced_txn_type = scenario_type["forced_txn_type"]

    # Set due times of transactions in series.
    due_times = []
    t = current_sim_time
    for _ in range(series_length - 1 if is_takeover else series_length):
        gap = rng.randint(gap_min, gap_max)
        t = t + timedelta(minutes=gap)
        due_times.append(t)

    if is_takeover:
        due_times = [min(due_time, window_limit) for due_time in due_times]
    else:
        due_times.pop(0)    # Remove first due time to avoid duplicate first time transaction.
        if due_times and due_times[-1] > window_limit:
            due_times[-1] = window_limit

    mule_counterparty_ids = []
    mule_amounts = []
    if scenario_name == "mule_fan_in":
        # account_id is the receiving mule account.
        # Each counterparty is a distinct source account sending a transfer_in to that same account.
        source_account_ids = [
            profile["account_id"]
            for profile in profiles
            if profile["account_id"] != customer_profile["account_id"]
        ]
        min_distinct_counterparties = scenario_type["min_distinct_counterparties"]
        if len(source_account_ids) < min_distinct_counterparties:
            raise ValueError(
                "Mule fan-in scenario requires at least "
                f"{min_distinct_counterparties} source accounts other than the mule account"
            )
        if series_length < min_distinct_counterparties:
            raise ValueError(
                "Mule fan-in series_length must be at least min_distinct_counterparties"
            )
        if series_length < scenario_type["min_count"]:
            raise ValueError("Mule fan-in series_length must be at least min_count")
        if scenario_type["max_amount"] * series_length < scenario_type["min_total_amount"]:
            raise ValueError(
                "Mule fan-in max_amount and series_length cannot meet min_total_amount"
            )

        distinct_sources = random.sample(source_account_ids, min_distinct_counterparties)
        mule_counterparty_ids = distinct_sources + [
            random.choice(distinct_sources)
            for _ in range(series_length - min_distinct_counterparties)
        ]
        random.shuffle(mule_counterparty_ids)

        amount_floor = max(
            scenario_type["min_amount"],
            scenario_type["min_total_amount"] / series_length,
        )
        # Bounded cents keep every amount at or above the floor, so the total still meets min_total_amount.
        mule_amounts = [
            bounded_cents(
                random.uniform(amount_floor, scenario_type["max_amount"]),
                amount_floor, scenario_type["max_amount"],
            )
            for _ in range(series_length)
        ]

    # Format scenario details as dict.
    scenario_data = {
        "scenario_id":          scenario_id,
        "current_sim_time":     current_sim_time,
        "account_id":           customer_profile["account_id"],
        "scenario_length":      series_length,
        "scenario_type":        scenario_name,
        "forced_txn_type":      forced_txn_type,
        "rules":                scenario_type,
        "due_times":            due_times,
        "event_index":          0,
        "mule_counterparty_ids": mule_counterparty_ids,
        "mule_amounts":         mule_amounts,
    }
    if scenario_name == DORMANT_ACTIVATION:
        amount_floor = max(
            Decimal(str(scenario_type["min_amount"])),
            Decimal(str(scenario_type["min_total_amount"])) / series_length,
        )
        # Round the lower bound up so the total still meets the threshold at cent precision.
        min_cents = int((amount_floor * 100).to_integral_value(rounding=ROUND_CEILING))
        max_amount = Decimal(str(scenario_type["max_amount"]))
        max_cents = int((max_amount * 100).to_integral_value(rounding=ROUND_FLOOR))
        if min_cents > max_cents:
            raise ValueError("Dormant activation amount bounds cannot meet min_total_amount")
        scenario_data["dormant_amounts"] = [
            Decimal(random.randint(min_cents, max_cents)).scaleb(-2)
            for _ in range(series_length)
        ]
    
    if is_takeover:
        account_baseline = account_baselines[customer_profile["account_id"]]
        scenario_data["takeover_device_id"] = new_device_id(customer_profile)
        scenario_data["takeover_location"] = behavior_rng.choice(unvisited_locations(customer_profile))
        scenario_data["takeover_channel"] = behavior_rng.choice(TAKEOVER_CHANNELS)
        scenario_data["takeover_amounts"] = plan_takeover_amounts(
            scenario_type, baseline_mean(account_baseline), series_length,
        )

    logging.warning(f"NEW SCENARIO: {scenario_id}")
    
    return scenario_data

def get_due_scenario(active_scenarios, current_sim_time):
    """Get oncoming due dates of active scenarios"""
    for s in active_scenarios:
        if s["due_times"] and s["due_times"][0] <= current_sim_time:
            return s
    return None

def get_forced_values(scenario_details):
    """Set forced amount and transaction type based on scenario type."""
    rules = scenario_details["rules"]
    scenario_type_name = scenario_details["scenario_type"]

    if scenario_type_name == "structuring":
        low = rules["threshold"] * rules["band_low_pct"]
        high = rules["threshold"] * rules["band_high_pct"]
        amount = bounded_cents(random.uniform(low, high), low, high)
    elif scenario_type_name == "smurfing":
        low, high = rules["min_amount"], rules["max_amount"]
        amount = bounded_cents(random.uniform(low, high), low, high)
    elif scenario_type_name == "mule_fan_in":
        amount = scenario_details["mule_amounts"][scenario_details["event_index"]]
    elif scenario_type_name == DORMANT_ACTIVATION:
        amount = scenario_details["dormant_amounts"][scenario_details["event_index"]]
    elif scenario_type_name == ACCOUNT_TAKEOVER:
        amount = scenario_details["takeover_amounts"][scenario_details["event_index"]]
    else:
        amount = None

    return rules["forced_txn_type"], amount

def choose_channel(txn_type, event_time):
    """Draw a channel allowed for txn_type, using the time band weights restricted to the allowed channels."""
    allowed = transaction_type_channels[txn_type]
    band_weights = config["channel"][get_time_band(event_time)]
    weights = [band_weights[c] for c in allowed]
    if sum(weights) <= 0:
        weights = [1] * len(allowed)    # no allowed channel is weighted in this band: split evenly
    return random.choices(allowed, weights=weights)[0]

def create_transaction_event(current_sim_time, customer_profile, is_poisoned, scenario_details, conn, *, event_time=None):
    """Create transaction event with details. Logs every event and save scenario related transactions to public.answer_key table."""

    # Get customer details
    transaction_id = uuid.uuid4()
    topic = config["topics"]["transactions_topic"]
    account_id = customer_profile['account_id']
    allow_account_behavior = not is_poisoned and event_time is None
    if event_time is None:
        event_time = current_sim_time
    produced_at = datetime.now(timezone.utc)
    scenario_name = scenario_details["scenario_type"] if is_poisoned else None
    rng = behavior_rng if scenario_name == ACCOUNT_TAKEOVER else random
    merchant_category = rng.choice(customer_profile["preferred_merchant_categories"])
    city = customer_profile["home_city"]
    country = customer_profile["home_country"]
    new_mobile_device = None
    if scenario_name == ACCOUNT_TAKEOVER:
        txn_type, amount = get_forced_values(scenario_details)
        channel = scenario_details["takeover_channel"]
        device_id = scenario_details["takeover_device_id"]
        location = scenario_details["takeover_location"]
        city, country = location["city"], location["country"]
    else:
        if is_poisoned:
            # Scenario type is fixed up front so the channel is compatible with it.
            txn_type = scenario_details["rules"]["forced_txn_type"]
        else:
            txn_type_order = [t.value for t in TxnType]
            txn_type_probabilities = [config["transaction_type_weights"][t] for t in txn_type_order]
            txn_type = random.choices(txn_type_order, weights=txn_type_probabilities)[0]
        channel = choose_channel(txn_type, event_time)
        amount = to_cents(np.random.lognormal(mean=customer_profile["avg_amount_mu"], sigma=customer_profile["avg_amount_sigma"]))

        device_id = None
        if channel == Channel.MOBILE.value:
            device_id = current_mobile_device.get(account_id, customer_profile["mobile_device_id"])
        elif channel == Channel.WEB.value:
            device_id = customer_profile["web_device_id"]

        if allow_account_behavior:
            behavior = config["account_behavior"]
            draw = behavior_rng.random()
            phone_probability = behavior["new_device_probability"]
            if draw < phone_probability and channel == Channel.MOBILE.value:
                new_mobile_device = device_id = new_device_id(customer_profile)
            elif phone_probability <= draw < phone_probability + behavior["travel_probability"]:
                location = behavior_rng.choice(behavior["foreign_locations"])
                city, country = location["city"], location["country"]

    # Sets currency of transaction according to location of customer
    if country == "TR":
        currency = config["currencies"]["TR"]
    elif country == "GB":
        currency = config["currencies"]["GB"]
    else:
        currency = config["currencies"]["EU"]

    # Overwriting ml/fraud activity on transaction
    if is_poisoned:
        for attempt in range(3):
            cur = conn.cursor()

            try:
                write_answer_key(
                    cur=cur, 
                    transaction_id=transaction_id, 
                    scenario_id=scenario_details["scenario_id"], 
                    scenario_type=scenario_details["scenario_type"], 
                    injected_at=datetime.now(timezone.utc)
                )
                cur.close()
                break       # Break the loop if write successfull.
            except Exception as e:
                cur.close()
                logging.error(f"answer_key write failed, attempt {attempt + 1}/3 | error={e}")
                if attempt == 2:
                    logging.critical("answer_key write failed after 3 attempts, label lost")
                else:
                    time.sleep(0.05)
            finally:
                cur.close()
        
        if scenario_name != ACCOUNT_TAKEOVER:
            txn_type, amount = get_forced_values(scenario_details)
    
    counterpart_id = str(uuid.uuid4())
    if scenario_name == "mule_fan_in":
        counterpart_id = scenario_details["mule_counterparty_ids"][
            scenario_details["event_index"]
        ]
    elif txn_type in (TxnType.TRANSFER_IN.value, TxnType.TRANSFER_OUT.value) and len(profiles) > 1:
        counterpart_id = str(rng.choice(profiles)["account_id"])
        while counterpart_id == account_id:
            counterpart_id = str(rng.choice(profiles)["account_id"])
    elif txn_type == TxnType.CARD_PAYMENT.value:
        counterpart_id = fake.bothify(text="MER-########")
    elif txn_type in (TxnType.CASH_DEPOSIT.value, TxnType.CASH_WITHDRAWAL.value):
        counterpart_id = fake.bothify(text="ATM-########")

    # Formatting whole record
    event_dict = {
        "transaction_id": str(transaction_id),
        "account_id": account_id,
        "counterparty_id": counterpart_id,
        "amount": amount,
        "currency": currency,
        "txn_type": txn_type,
        "merchant_category": merchant_category,
        "channel": channel,
        "city": city,
        "country": country,
        "event_time": event_time,
        "produced_at": produced_at,
        "device_id": device_id,
    }

    try:
        transaction = Transaction(**event_dict)     # Validates transaction details
    except ValidationError as e:
        logging.error(f"Validation failed, transaction skipped | error={e}")
        return None

    payload = transaction.model_dump(mode="json")   # Dumps transaction details into JSON
    producer.produce(                               # Sends transaction to redpanda
        topic=topic,
        key=str(account_id).encode("utf-8"),
        value=json.dumps(payload).encode("utf-8"),
        callback=delivery_callback,
    )
    visited_countries.setdefault(account_id, {customer_profile["home_country"]}).add(transaction.country)
    if transaction.device_id is not None:
        account_devices.setdefault(account_id, set()).add(transaction.device_id)
    if new_mobile_device is not None:
        current_mobile_device[account_id] = new_mobile_device
    account_baseline = account_baselines.setdefault(account_id, {"count": 0, "amounts": []})
    takeover_rules = scenario["scenario_types"].get(ACCOUNT_TAKEOVER, scenario_types[ACCOUNT_TAKEOVER])
    if account_baseline["count"] < takeover_rules["learning_txn_count"]:
        account_baseline["amounts"].append(transaction.amount)
    account_baseline["count"] += 1
    producer.poll(0)                                # process delivery callbacks without blocking

    if scenario_name in ("mule_fan_in", DORMANT_ACTIVATION, ACCOUNT_TAKEOVER):
        scenario_details["event_index"] += 1

    # Logging transaction
    logging.info(
        f"{'New transaction'                            :<14} | "
        f"{'type=' + txn_type                           :<20} | "
        f"{'acc=' + str(account_id)[:8]                 :<13} | "
        f"{'cnt=' + str(counterpart_id)[:8]             :<13} | "
        f"{'ch=' + channel                              :<11} | "
        f"{'amount=' + f'{amount:.2f}'                  :<14} | "
        f"{'currency=' + currency                       :<5} | "
        f"{'merch=' + merchant_category                 :<22} | "
        f"{'time=' + event_time.strftime('%H:%M:%S')    :<14} | "
        f"{'loc=' + city + '/' + country                :<20}"
    )

    # Return transaction
    return {
        "transaction_id":   str(transaction_id),
        "account_id":       account_id,
        "counterparty_id":  counterpart_id,
        "topic":            topic,
        "merchant_category":merchant_category,
        "amount":           amount,
        "currency":         currency,
        "channel":          channel,
        "city":             city,
        "country":          country,
        "event_time":       event_time,
        "produced_at":      produced_at,
        "device_id":        device_id,
    }

def create_producer(bootstrap_servers):
    """Creates the Kafka producer that publishes transactions."""
    return confluent_kafka.Producer({
        "bootstrap.servers": bootstrap_servers,
    })

def select_scenario(active_scenarios):
    """Select a scenario type and an eligible account that is free to start it."""
    active_account_ids = {details["account_id"] for details in active_scenarios}
    normal_candidates = []
    dormant_candidates = []
    for profile in profiles:
        account_id = profile["account_id"]
        if account_id not in active_account_ids:
            candidates = dormant_candidates if account_id in dormant_pool else normal_candidates
            candidates.append(profile)

    scenario_choices = {
        name: dormant_candidates if name == DORMANT_ACTIVATION else normal_candidates
        for name in scenario["scenario_types"] if name != ACCOUNT_TAKEOVER
    }
    available_types = [name for name, candidates in scenario_choices.items() if candidates]
    takeover_rules = scenario["scenario_types"].get(ACCOUNT_TAKEOVER)
    if takeover_rules is not None:
        takeover_candidates = [
            profile for profile in normal_candidates if eligible_takeover_victim(profile, takeover_rules)
        ]
        # Keep the available types equally likely while drawing takeover choices separately.
        if takeover_candidates and behavior_rng.randrange(len(available_types) + 1) == 0:
            return behavior_rng.choice(takeover_candidates), takeover_rules
    if not available_types:
        return None, None

    name = random.choice(available_types)
    return random.choice(scenario_choices[name]), scenario["scenario_types"][name]


def organic_cum_weights():
    """Return cumulative weekly_txn_frequency weights, rebuilt only when the profiles list is replaced or resized."""
    global organic_weights
    if organic_weights is None or organic_weights[0] is not profiles or len(organic_weights[1]) != len(profiles):
        organic_weights = (profiles, list(accumulate(profile["weekly_txn_frequency"] for profile in profiles)))
    return organic_weights[1]


def choose_organic_profile():
    """Draw a non-dormant profile in proportion to weekly_txn_frequency. Returns None if no profile is eligible."""
    if not profiles:
        return None
    cum_weights = organic_cum_weights()
    profile = random.choices(profiles, cum_weights=cum_weights)[0]
    if profile["account_id"] in dormant_pool:
        # Redraw only if an eligible profile exists, otherwise the loop would never end.
        if not any(p["account_id"] not in dormant_pool and p["weekly_txn_frequency"] > 0 for p in profiles):
            return None
        while profile["account_id"] in dormant_pool:
            profile = random.choices(profiles, cum_weights=cum_weights)[0]
    return profile


def produce_next_transaction(current_sim_time, active_scenarios, completed_scenarios, conn, allow_new_scenarios=True) -> None:
    """Emit a due series event, start a scenario, or emit a normal transaction."""
    due_scenario = get_due_scenario(active_scenarios, current_sim_time)

    if due_scenario is not None:    # If there is an active scenario going on with oncoming due date
        # Create next transaction in scenario
        trx_user = next(p for p in profiles if p["account_id"] == due_scenario["account_id"])   # Find scenario user
        due_time = due_scenario["due_times"].pop(0)
        is_dormant = due_scenario["scenario_type"] == DORMANT_ACTIVATION
        # Keep these series in their simulated windows even if production runs late.
        use_due_time = is_dormant or due_scenario["scenario_type"] == ACCOUNT_TAKEOVER
        event_time = due_time if use_due_time else current_sim_time
        create_transaction_event(event_time, trx_user, is_poisoned=True, scenario_details=due_scenario, conn=conn)

        # Checks if scenario is over or not. If it is, removes from active_scenarios list and append it into completed_scenarios.
        if not due_scenario["due_times"]:
            active_scenarios.remove(due_scenario)
            completed_scenarios.append(due_scenario)
            if is_dormant:
                dormant_pool.pop(trx_user["account_id"])
            logging.warning(f"SCENARIO COMPLETED: {due_scenario}")
        return

    # Allows maximum max_active_scenarios active scenario at the same time.
    if len(active_scenarios) >= max_active_scenarios:
        trigger_possibility_true = scenario["trigger_possibility"]["capacity_full"]["true_possibility"]
        trigger_possibility_false = scenario["trigger_possibility"]["capacity_full"]["false_possibility"]
    else:
        trigger_possibility_true = scenario["trigger_possibility"]["capacity_available"]["true_possibility"]
        trigger_possibility_false = scenario["trigger_possibility"]["capacity_available"]["false_possibility"]

    trigger_probability = allow_new_scenarios and random.choices([True,False],weights=[trigger_possibility_true, trigger_possibility_false])[0]

    if trigger_probability:
        trx_user, scenario_type = select_scenario(active_scenarios)
        if scenario_type is not None:
            scenario_details = create_scenario(current_sim_time, trx_user, scenario_type)
            if scenario_type["name"] == DORMANT_ACTIVATION:
                gap = max(
                    timedelta(days=scenario_type["min_dormant_days"] + 1),
                    dormant_pool[trx_user["account_id"]],
                )
                create_transaction_event(
                    current_sim_time, trx_user, is_poisoned=False, scenario_details=None,
                    conn=conn, event_time=current_sim_time - gap,
                )
            create_transaction_event(current_sim_time, trx_user, is_poisoned=True, scenario_details=scenario_details, conn=conn)
            active_scenarios.append(scenario_details)
            return

    trx_user = choose_organic_profile()
    if trx_user is None:
        return
    create_transaction_event(current_sim_time, trx_user, is_poisoned=False, scenario_details=None, conn=conn)

def advance_clock(current_sim_time):
    """Moves the simulated clock to the next arrival and sleeps the compressed real time."""
    wait_time = create_wait_time(rate=base_rate_per_second, time=current_sim_time)
    time.sleep(wait_time / time_compression_factor)
    return current_sim_time + timedelta(seconds=wait_time)

def run_simulation(current_sim_time, conn, days, transactions_per_day):
    """
    Runs the simulation for the given number of days, then drains: normal traffic continues without new
    scenarios until every active scenario has produced all of its transactions. This way no scenario series
    is cut off when the producer stops. Returns the final simulated time and the completed scenarios.
    """
    active_scenarios = []
    completed_scenarios = []

    for day in range(days):
        logging.info(f"Day: {day}")
        for _ in range(transactions_per_day):
            produce_next_transaction(current_sim_time, active_scenarios, completed_scenarios, conn)
            current_sim_time = advance_clock(current_sim_time)

    logging.info(f"Days finished, finishing active scenarios | active={len(active_scenarios)}")
    while active_scenarios:
        produce_next_transaction(current_sim_time, active_scenarios, completed_scenarios, conn, allow_new_scenarios=False)
        current_sim_time = advance_clock(current_sim_time)

    logging.info(f"All scenarios finished | completed={len(completed_scenarios)}")
    return current_sim_time, completed_scenarios

def main(current_sim_time) -> None:
    global producer
    producer = create_producer(config["kafka"]["bootstrap_servers"])
    logging.info(f"Simulation started at {current_sim_time} | days={simulation_days}")

    # Establish connection with PostgreSQL db.
    conn = psycopg2.connect(
        host=       config["postgres"]["host"],
        port=       config["postgres"]["port"],
        user=       config["postgres"]["user"],
        password=   os.environ["APP_PRODUCER_DB_PASSWORD"],
        dbname=     config["postgres"]["dbname"],
    )
    conn.autocommit = True

    current_sim_time, _ = run_simulation(current_sim_time, conn, simulation_days, daily_transaction_limit)

    conn.close()
    producer.flush()
    logging.info(f"Simulation ended at {current_sim_time}")

if __name__ == "__main__":
    
    script_start_time = datetime.now()
    logging.info(f"Script started at {script_start_time}.")

    main(current_sim_time=simulation_start_time)
    
    script_end_time = datetime.now()
    logging.info(f"Script ended at {script_end_time}. Execution duration: {script_end_time - script_start_time}")
