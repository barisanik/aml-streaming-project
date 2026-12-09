""" /scripts/simulator/txn_consumer.py
# ============================================================
#   Script: Transaction Consumer
# ============================================================
#   Purpose: 
#       Listen and record transactions.
#
#   Logic:
#    - Listens for transactions on the Redpanda message queue.
#    - If it does not match the expected schema, sends it to the DLQ (dead letter queue).
#    - Stores transactions on buffer, flushes them to Postgres on periodic intervals or when buffer is full.
#    - Updates heartbeat record periodically for the dashboard.
#
#   Usage:
#    - Change directory to project root
#    - Run following command: "python scripts/simulator/txn_consumer.py"
"""

import sys
import os
from pathlib import Path

import json
import yaml

from datetime import datetime, timezone

from pydantic import ValidationError
import logging
from dotenv import load_dotenv
import confluent_kafka
import psycopg2
from psycopg2.extras import execute_values, Json
import uuid

load_dotenv()

### Initial parameters ###

## PATHS
# Project Path
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
LOG_DIR = PROJECT_ROOT / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)      # Create logs folder if it does not exist yet

# Config Paths
CONFIG_PATH = Path(__file__).resolve().parent.parent.parent / "configs" / "consumer_config.yml"
WINDOW_CONFIG_PATH = Path(__file__).resolve().parent.parent.parent / "configs" / "window_config.yml"
SCENARIO_CONFIG_PATH = Path(__file__).resolve().parent.parent.parent / "configs" / "scenario_config.yml"
DETECTOR_DIR = Path(__file__).resolve().parent.parent.parent / "scripts" / "detector"
SHARED_DIR = PROJECT_ROOT / "shared"

sys.path.insert(0, str(SHARED_DIR))
sys.path.insert(0, str(DETECTOR_DIR))

from schemas import Alert, Channel, Transaction, TxnType
from account_baseline import AccountBaseline
from account_history import AccountHistory
from window_state import WindowState
from rule_engine import (
    check_account_takeover,
    check_dormant_activation,
    check_mule_fan_in,
    check_smurfing,
    check_structuring,
    qualifies_account_takeover,
    qualifies_dormant_activation,
    qualifies_mule_fan_in,
    qualifies_smurfing,
    qualifies_structuring,
    summarize_account_takeover,
    summarize_dormant_activation,
    summarize_mule_fan_in,
)

# Logging parameters
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.StreamHandler(),                                                    # Enables visibility on console
        logging.FileHandler(LOG_DIR / "txn_consumer.log", encoding="utf-8"),        # Enables recording on a file
    ],
)

def load_config(path: Path) -> dict:
    """Loads yaml files specificly."""
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)

## CONFIGS
config = load_config(CONFIG_PATH)
dlq_topic = config["topics"]["dlq_topic"]
alerts_topic = config["topics"]["alerts_topic"]
heartbeat_interval_seconds = config["heartbeat"]["interval_seconds"]
offset_lookup_timeout_seconds = config["heartbeat"]["offset_lookup_timeout_seconds"]

# Window Config
window_config = load_config(WINDOW_CONFIG_PATH)
window_config = window_config["window_length"]

# Scenario Config
scenario_config = load_config(SCENARIO_CONFIG_PATH)
scenario_config = scenario_config["scenario_types"]

# Consumer Config Parameters
consumer_group = config["kafka"]["consumer_group"]
transactions_topic = config["topics"]["transactions_topic"]
batch_max_size = config["batch"]["max_size"]
flush_interval_ms = config["batch"]["flush_interval_ms"]

# Scenario Config Parameters
structuring_rule_id = scenario_config["structuring"]["rule_id"]
structuring_severity = scenario_config["structuring"]["severity"]

smurfing_rule_id = scenario_config["smurfing"]["rule_id"]
smurfing_severity = scenario_config["smurfing"]["severity"]

mule_fan_in_rule_id = scenario_config["mule_fan_in"]["rule_id"]
mule_fan_in_severity = scenario_config["mule_fan_in"]["severity"]

dormant_activation_config = scenario_config["dormant_activation"]
dormant_activation_rule_id = dormant_activation_config["rule_id"]
dormant_activation_severity = dormant_activation_config["severity"]

account_takeover_config = scenario_config["account_takeover"]
account_takeover_rule_id = account_takeover_config["rule_id"]
account_takeover_severity = account_takeover_config["severity"]

## FUNCTIONS
def create_consumer(bootstrap_servers, group_id, topic):
    """Creates a Kafka consumer subscribed to the transactions topic. Offsets are committed manually."""
    consumer = confluent_kafka.Consumer({
        "bootstrap.servers": bootstrap_servers,
        "group.id": group_id,
        "auto.offset.reset": "earliest",   # Start from beginning if no committed offset exists yet
        "enable.auto.commit": False,       # Commit manually, only after a successful batch flush
    })
    consumer.subscribe([topic])
    return consumer

def create_producer(bootstrap_servers):
    """Creates a Kafka producer. Used for the DLQ (invalid transactions) and for alerts."""
    return confluent_kafka.Producer({
        "bootstrap.servers": bootstrap_servers,
    })

def connect_postgres(postgres_config, password):
    """Opens an autocommit Postgres connection with the given connection settings."""
    conn = psycopg2.connect(
        host=       postgres_config["host"],
        port=       postgres_config["port"],
        user=       postgres_config["user"],
        password=   password,
        dbname=     postgres_config["dbname"],
    )
    conn.autocommit = True
    return conn

def dlq_delivery_callback(err, msg):
    """Logs writing error of DLQ messages."""
    if err is not None:
        logging.error(f"DLQ delivery failed | error={err}")

def alert_delivery_callback(err, msg):
    """Log alert delivery errors."""
    if err is not None:
        logging.error(f"Alert delivery failed | error={err} | key={msg.key()}")

def flush_buffer(conn, buffer):
    """Writes buffered transactions to raw.transactions in one batch insert."""
    if not buffer:
        return

    rows = [
        (
            t.transaction_id,
            t.account_id,
            t.counterparty_id,
            t.amount,
            t.currency,
            t.txn_type.value,
            t.merchant_category,
            t.channel.value,
            t.city,
            t.country,
            t.event_time,
            t.produced_at,
            t.device_id,
        )
        for t in buffer
    ]

    sql = """
        INSERT INTO raw.transactions (
            transaction_id, 
            account_id, 
            counterparty_id, 
            amount, 
            currency,
            txn_type, 
            merchant_category, 
            channel, 
            city, 
            country,
            event_time, 
            produced_at, 
            device_id
        )
        VALUES %s
        ON CONFLICT (transaction_id) DO NOTHING
    """

    cur = conn.cursor()
    try:
        execute_values(cur, sql, rows)
    finally:
        cur.close()

def get_log_end_offset(consumer, tp):
    """Returns the partition's high watermark (offset of the next message to be produced), or None if it is not known yet."""
    try:
        # Cached value comes from the last fetch response, so the lookup does not block the consume loop.
        _, high = consumer.get_watermark_offsets(tp, cached=True)
    except Exception as e:
        logging.warning(f"Watermark lookup failed | partition={tp.partition} | error={e}")
        return None
    return high if high >= 0 else None

def write_heartbeat(conn, consumer, consumer_group, topic, messages_processed_by_partition):
    """Writes committed offset and partition end offset per partition to ops.consumer_heartbeat. Lag is log_end_offset - committed_offset."""
    partitions = consumer.assignment()
    if not partitions:
        return  # No partitions assigned yet, nothing to report

    # Returns new TopicPartition objects. A negative offset means the group has not committed on that partition yet.
    partitions = consumer.committed(partitions, timeout=offset_lookup_timeout_seconds)

    rows = [
        (
            consumer_group,
            topic,
            tp.partition,
            tp.offset,
            get_log_end_offset(consumer, tp),
            messages_processed_by_partition.get(tp.partition, 0),
            datetime.now(timezone.utc),
        )
        for tp in partitions
    ]

    sql = """
        INSERT INTO ops.consumer_heartbeat (
            consumer_group,
            topic,
            partition,
            committed_offset,
            log_end_offset,
            messages_processed,
            heartbeat_at
        )
        VALUES %s
        ON CONFLICT (consumer_group, topic, partition)
        DO UPDATE SET
            committed_offset = EXCLUDED.committed_offset,
            log_end_offset = EXCLUDED.log_end_offset,
            messages_processed = EXCLUDED.messages_processed,
            heartbeat_at = EXCLUDED.heartbeat_at
    """

    cur = conn.cursor()
    try:
        execute_values(cur, sql, rows)
    finally:
        cur.close()

def write_alert(conn, transaction, rule_id, rule_name, severity, window_summary, alert_time, metrics=None):
    """Write a detected alert to raw.alerts."""
    window_summary_data = {
        "transactions": [t.model_dump(mode="json") for t in window_summary]
    }
    if metrics is not None:
        window_summary_data["metrics"] = metrics
    alert = Alert(
        alert_id=str(uuid.uuid4()),
        transaction_id=transaction.transaction_id,
        account_id=transaction.account_id,
        rule_id=rule_id,
        rule_name=rule_name,
        severity=severity,
        window_summary=window_summary_data,
        event_time=transaction.event_time,
        alert_time=alert_time,
        detection_latency_ms=int(
            (alert_time - transaction.produced_at).total_seconds() * 1000
        ),
    )
    
    rows = [
        (
            alert.alert_id,
            alert.transaction_id,
            alert.account_id,
            alert.rule_id,
            alert.rule_name,
            alert.severity.value,
            Json(alert.window_summary),
            alert.event_time,
            alert.alert_time,
            alert.detection_latency_ms,
        )
    ]

    sql = """
    INSERT INTO raw.alerts (
        alert_id, 
        transaction_id, 
        account_id, 
        rule_id,
        rule_name, 
        severity,
        window_summary,
        event_time,
        alert_time,
        detection_latency_ms
    )
    VALUES %s
    """

    cur = conn.cursor()
    try:
        execute_values(cur, sql, rows)
    finally:
        cur.close()

    return alert

def publish_alert(producer, topic, alert):
    """Publish a stored alert to Redpanda."""
    payload = alert.model_dump(mode="json")
    producer.produce(
        topic=topic,
        key=alert.account_id.encode("utf-8"),
        value=json.dumps(payload).encode("utf-8"),
        callback=alert_delivery_callback,
    )
    producer.poll(0)

def parse_transaction(transaction_raw, dlq_producer, dlq_topic):
    """Validates a raw message. Invalid payloads are sent to the DLQ as original bytes and None is returned."""
    try:
        transaction_dict = json.loads(transaction_raw)
        return Transaction(**transaction_dict)                  # Validates transaction details
    except (json.JSONDecodeError, ValidationError) as e:        # If validation fails, write message to dead letter queue.
        logging.error(f"Validation failed, transaction sent to DLQ | error={e}")
        try:
            dlq_producer.produce(
                topic=dlq_topic,
                value=transaction_raw,   # Send the original raw bytes
                callback=dlq_delivery_callback,
            )
            dlq_producer.poll(0)
        except Exception as dlq_err:
            logging.critical(f"DLQ publish failed | error={dlq_err}")
        return None

def evaluate_transaction(conn, window_state, account_history, account_baseline, alert_producer, alerts_topic, transaction):
    """Records the transaction for each rule, then stores and publishes triggered alerts."""
    account_history.record(transaction)
    account_baseline.record(transaction)
    window_state.add_transaction("structuring", transaction)
    window_state.add_transaction("smurfing", transaction)
    window_state.add_transaction("mule_fan_in", transaction)

    alert_time = datetime.now(timezone.utc)

    # Check if recent activites are suspicious or not.
    # A rule alerts only when the incoming transaction is one the rule counts and the window is above the threshold.
    is_structuring, structuring_txns = check_structuring(window_state, transaction.account_id)
    is_smurfing, smurfing_txns = check_smurfing(window_state, transaction.account_id)
    is_mule_fan_in, mule_fan_in_txns = check_mule_fan_in(window_state, transaction.account_id)
    is_dormant, dormant_txns = check_dormant_activation(account_history, transaction.account_id)
    is_takeover, takeover_txns = check_account_takeover(account_baseline, transaction.account_id)
    is_structuring = is_structuring and qualifies_structuring(transaction)
    is_smurfing = is_smurfing and qualifies_smurfing(transaction)
    is_mule_fan_in = is_mule_fan_in and qualifies_mule_fan_in(transaction)
    is_dormant = is_dormant and qualifies_dormant_activation(transaction)

    is_takeover = is_takeover and qualifies_account_takeover(
        transaction, account_baseline.session(transaction.account_id)
    )

    # If it is, insert related information to raw.alerts first, then publish and log them.
    alerts = []
    if is_structuring:
        alert = write_alert(conn, transaction, structuring_rule_id, "structuring", structuring_severity, structuring_txns, alert_time)
        publish_alert(alert_producer, alerts_topic, alert)
        alerts.append(alert)
        logging.warning(f"Structuring rule triggered | account id:{transaction.account_id} | transaction id:{transaction.transaction_id}")
    if is_smurfing:
        alert = write_alert(conn, transaction, smurfing_rule_id, "smurfing", smurfing_severity, smurfing_txns, alert_time)
        publish_alert(alert_producer, alerts_topic, alert)
        alerts.append(alert)
        logging.warning(f"Smurfing rule triggered | account id:{transaction.account_id} | transaction id:{transaction.transaction_id}")
    if is_mule_fan_in:
        alert = write_alert(
            conn,
            transaction,
            mule_fan_in_rule_id,
            "mule_fan_in",
            mule_fan_in_severity,
            mule_fan_in_txns,
            alert_time,
            metrics=summarize_mule_fan_in(mule_fan_in_txns),
        )
        publish_alert(alert_producer, alerts_topic, alert)
        alerts.append(alert)
        logging.warning(f"Mule fan-in rule triggered | account id:{transaction.account_id} | transaction id:{transaction.transaction_id}")
    if is_dormant:
        alert = write_alert(
            conn,
            transaction,
            dormant_activation_rule_id,
            dormant_activation_config["name"],
            dormant_activation_severity,
            dormant_txns,
            alert_time,
            metrics=summarize_dormant_activation(account_history, transaction.account_id, dormant_txns),
        )
        publish_alert(alert_producer, alerts_topic, alert)
        alerts.append(alert)
        logging.warning(f"Dormant activation rule triggered | account id:{transaction.account_id} | transaction id:{transaction.transaction_id}")

    if is_takeover:
        alert = write_alert(
            conn,
            transaction,
            account_takeover_rule_id,
            account_takeover_config["name"],
            account_takeover_severity,
            takeover_txns,
            alert_time,
            metrics=summarize_account_takeover(account_baseline, transaction.account_id, takeover_txns),
        )
        publish_alert(alert_producer, alerts_topic, alert)
        alerts.append(alert)
        logging.warning(f"Account takeover rule triggered | account id:{transaction.account_id} | transaction id:{transaction.transaction_id}")

    return alerts

def run(consumer, dlq_producer, alert_producer, conn, window_state, account_history, account_baseline, consumer_group, transactions_topic, alerts_topic, dlq_topic, should_stop=lambda: False):
    """Consume loop. Runs until should_stop() returns True or KeyboardInterrupt, then flushes the remaining buffer."""
    buffer = [] # Transaction buffer
    last_flush_time = datetime.now()
    last_heartbeat_time = datetime.now()
    messages_processed_by_partition = {}  # {partition_number: count}

    try:
        while not should_stop():
            msg = consumer.poll(timeout=1.0)    # Checks for new transactions

            heartbeat_elapsed_s = (datetime.now() - last_heartbeat_time).total_seconds()
            if heartbeat_elapsed_s >= heartbeat_interval_seconds:   # If last heartbeat is [heartbeat_interval_seconds] seconds ago.
                try:
                    write_heartbeat(conn, consumer, consumer_group, transactions_topic, messages_processed_by_partition)    # Overwrite current timestamp as heartbeat (non-historical record).
                    last_heartbeat_time = datetime.now()                                                                    # Update the last heartbeat variable.
                except Exception as e:
                    logging.error(f"Heartbeat write failed | error={e}")

            if msg is not None and msg.error():     # If message is broken log message error.
                logging.error(f"Consumer error | error={msg.error()}")
            elif msg is not None:
                transaction = parse_transaction(msg.value(), dlq_producer, dlq_topic)
                if transaction is not None:
                    buffer.append(transaction)  # Add transaction to buffer, waiting for flush on batch max size limit or flush interval.
                    evaluate_transaction(conn, window_state, account_history, account_baseline, alert_producer, alerts_topic, transaction)

                    partition = msg.partition() # Get partition number from Kafka.
                    messages_processed_by_partition[partition] = messages_processed_by_partition.get(partition, 0) + 1  # Increase per-partition processed message count.

            # Checked on idle polls too, so the last batch is not held back until the next message arrives.
            elapsed_ms = (datetime.now() - last_flush_time).total_seconds() * 1000
            if buffer and (len(buffer) >= batch_max_size or elapsed_ms >= flush_interval_ms):    # If it is more than [flush_interval_ms] ms or buffer has [batch_max_size] or more transactions
                try:
                    flush_buffer(conn, buffer)                                          # Record transactions from buffer to Postgres.
                    consumer.commit(asynchronous=False)                                 # Commit Kafka offset.
                    logging.info(f"Flushed {len(buffer)} records to raw.transactions")  # Log the flush result.
                    buffer.clear()                                                      # Clear buffer.
                    last_flush_time = datetime.now()                                    # Update last flush time.
                except Exception as e:
                    logging.critical(f"Batch flush failed, will retry next cycle | error={e}")

    except KeyboardInterrupt:
        logging.info("Shutdown signal received")
    finally:

        if buffer:                                          # If loop is broken and buffer is not empty, flush remaining transactions in buffer for the last time.
            try:
                flush_buffer(conn, buffer)
                consumer.commit(asynchronous=False)
                logging.info(f"Final flush: {len(buffer)} records written before shutdown")
            except Exception as e:
                logging.critical(f"Final flush failed | error={e}")

        try:
            write_heartbeat(conn, consumer, consumer_group, transactions_topic, messages_processed_by_partition)    # Leave the final committed offsets in the heartbeat table.
        except Exception as e:
            logging.error(f"Final heartbeat write failed | error={e}")

def main() -> None:

    bootstrap_servers = config["kafka"]["bootstrap_servers"]
    conn = connect_postgres(config["postgres"], os.environ["APP_CONSUMER_DB_PASSWORD"])
    consumer = create_consumer(bootstrap_servers, consumer_group, transactions_topic)
    dlq_producer = create_producer(bootstrap_servers)       # Keeps transactions that fail validation.
    alert_producer = create_producer(bootstrap_servers)

    window_state = WindowState(window_config)
    account_history = AccountHistory(dormant_activation_config)
    account_baseline = AccountBaseline(account_takeover_config)

    logging.info("Consumer started")
    try:
        run(consumer, dlq_producer, alert_producer, conn, window_state, account_history, account_baseline, consumer_group, transactions_topic, alerts_topic, dlq_topic)
    finally:
        conn.close()
        dlq_producer.flush()
        alert_producer.flush()
        consumer.close()
        logging.info("Consumer closed")

if __name__ == "__main__":

    script_start_time = datetime.now()
    logging.info(f"Script started at {script_start_time}.")

    main()

    script_end_time = datetime.now()
    logging.info(f"Script ended at {script_end_time}. Execution duration: {script_end_time - script_start_time}")
