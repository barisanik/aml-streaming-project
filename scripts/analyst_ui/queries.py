"""Read-only PostgreSQL queries for the analyst UI."""

import os
from contextlib import closing
from pathlib import Path

import psycopg2
import yaml
from dotenv import load_dotenv
from psycopg2.extras import RealDictCursor

PROJECT_ROOT = Path(__file__).resolve().parents[2]
POSTGRES_CONFIG_PATH = PROJECT_ROOT / "configs" / "postgres_config.yml"
ENV_PATH = PROJECT_ROOT / ".env"
OVERALL_SCOPE = "overall"
ROW_LIMIT = 5000
ACCOUNT_LIMIT = 500
FILTER_OPTION_LIMIT = 500
ALERT_LABELS = ("true_positive", "scenario_related", "cross_rule", "false_positive")
REVIEW_ALERT_LABELS = ("false_positive", "scenario_related")
SCENARIO_STATUSES = ("Missed", "Detected", "Not yet evaluable")

OVERVIEW_SQL = """
    SELECT
        scope,
        rule_id,
        scenarios_evaluated,
        scenarios_detected,
        recall,
        recall_related,
        precision_strict,
        precision_related,
        precision_detections,
        unique_triggers,
        p50_detection_latency_ms,
        p95_detection_latency_ms,
        summary_sentence,
        evaluated_at
    FROM analytics.mart_detection_performance
    ORDER BY (scope = %s) DESC, scope
"""

SCENARIO_TYPES_SQL = """
    SELECT DISTINCT scenario_type
    FROM analytics.int_scenario_detection
    ORDER BY scenario_type
    LIMIT %s
"""

SCENARIOS_SQL = """
    WITH scenarios AS (
        SELECT
            scenario_id::text AS scenario_id,
            scenario_type,
            account_id::text AS account_id,
            expected_rule_id,
            CASE
                WHEN NOT is_evaluable THEN 'Not yet evaluable'
                WHEN is_detected THEN 'Detected'
                ELSE 'Missed'
            END AS status,
            is_evaluable,
            is_detected,
            is_detected_related,
            injected_transaction_count,
            stored_transaction_count,
            first_injected_at,
            last_injected_at,
            first_alert_time,
            first_detection_latency_ms
        FROM analytics.int_scenario_detection
        WHERE (%s::text IS NULL OR scenario_type = %s)
          AND (%s::boolean IS NULL OR is_evaluable = %s)
          AND (%s::uuid IS NULL OR account_id = %s::uuid)
    )
    SELECT *
    FROM scenarios
    WHERE (%s::text IS NULL OR status = %s)
    ORDER BY (status = 'Missed') DESC, last_injected_at DESC, scenario_id
    LIMIT %s
"""

ALERT_RULES_SQL = """
    SELECT DISTINCT rule_id
    FROM analytics.int_alert_evaluation
    ORDER BY rule_id
    LIMIT %s
"""

ALERT_FILTER_PREDICATES = """
    WHERE (%s::text IS NULL OR rule_id = %s)
      AND (%s::text[] IS NULL OR evaluation_label = ANY(%s::text[]))
      AND (NOT %s OR is_first_trigger)
      AND (%s::uuid IS NULL OR account_id = %s::uuid)
"""

ALERT_COUNTS_SQL = f"""
    SELECT rule_id, evaluation_label, COUNT(*) AS alert_count
    FROM analytics.int_alert_evaluation
{ALERT_FILTER_PREDICATES}
    GROUP BY rule_id, evaluation_label
    ORDER BY rule_id, evaluation_label
"""

DAILY_ALERT_COUNTS_SQL = f"""
    SELECT (event_time AT TIME ZONE %s)::date AS event_day,
           evaluation_label, COUNT(*) AS alert_count
    FROM analytics.int_alert_evaluation
{ALERT_FILTER_PREDICATES}
      AND event_time IS NOT NULL
    GROUP BY event_day, evaluation_label
    ORDER BY event_day, evaluation_label
"""

ALERT_SEVERITY_COUNTS_SQL = f"""
    SELECT rule_id, severity, COUNT(*) AS alert_count
    FROM analytics.int_alert_evaluation
{ALERT_FILTER_PREDICATES}
    GROUP BY rule_id, severity
    ORDER BY rule_id, severity
"""

ALERTS_SQL = f"""
    SELECT
        alert_id::text AS alert_id,
        transaction_id::text AS transaction_id,
        account_id::text AS account_id,
        rule_id,
        rule_name,
        severity,
        evaluation_label,
        is_first_trigger,
        matched_scenario_id::text AS matched_scenario_id,
        event_time,
        alert_time,
        detection_latency_ms
    FROM analytics.int_alert_evaluation
{ALERT_FILTER_PREDICATES}
    ORDER BY alert_time DESC, alert_id
    LIMIT %s
"""

ACCOUNTS_SQL = """
    WITH account_sources AS (
        SELECT account_id, country, FALSE AS has_scenario, FALSE AS has_alert
        FROM analytics.mart_account_timeline
        WHERE account_txn_seq = 1
        UNION ALL
        SELECT DISTINCT account_id, NULL, TRUE, FALSE
        FROM analytics.int_scenario_detection
        WHERE account_id IS NOT NULL
        UNION ALL
        SELECT DISTINCT account_id, NULL, FALSE, TRUE
        FROM analytics.int_alert_evaluation
    ),
    accounts AS (
        SELECT
            account_id,
            COALESCE(MAX(country), 'Unknown') AS country_key,
            BOOL_OR(has_scenario) AS has_scenario,
            BOOL_OR(has_alert) AS has_alert
        FROM account_sources
        GROUP BY account_id
    ),
    numbered_accounts AS (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY country_key ORDER BY account_id) AS country_number
        FROM accounts
    ),
    account_labels AS (
        SELECT *, country_key || '-' ||
            LPAD(country_number::text, GREATEST(4, LENGTH(country_number::text)), '0') ||
            ' (' || LEFT(account_id::text, 8) || ')' AS label
        FROM numbered_accounts
    )
    SELECT account_id::text AS account_id, label
    FROM account_labels
    WHERE (NOT %s OR has_scenario)
      AND (NOT %s OR has_alert)
      AND (STRPOS(LOWER(label), LOWER(%s)) > 0 OR STARTS_WITH(account_id::text, LOWER(%s)))
    ORDER BY country_key COLLATE "C", country_number, account_id
    LIMIT %s
"""

TIMELINE_SQL = """
    WITH transactions AS (
        SELECT
            t.transaction_id,
            t.account_txn_seq,
            t.event_time,
            t.txn_type,
            t.channel,
            t.amount,
            t.currency,
            t.city,
            t.country,
            t.device_id,
            t.previous_device_id,
            t.days_since_previous_txn,
            t.device_changed,
            t.is_new_device,
            t.city_changed,
            t.country_changed,
            t.is_new_country,
            t.alert_rule_ids,
            t.alert_rule_names,
            t.alert_max_severity,
            t.first_alert_time,
            ak.scenario_type AS injected_scenario,
            ak.scenario_id::text AS scenario_id,
            ak.injected_at
        FROM analytics.mart_account_timeline AS t
        LEFT JOIN analytics.stg_answer_key AS ak ON ak.transaction_id = t.transaction_id
        WHERE t.account_id = %s::uuid
          AND (NOT %s OR ak.scenario_id IS NOT NULL)
        ORDER BY t.account_txn_seq
        LIMIT %s
    ),
    alert_labels AS (
        SELECT
            a.transaction_id,
            STRING_AGG(DISTINCT a.evaluation_label, ', ' ORDER BY a.evaluation_label) AS evaluation_labels
        FROM analytics.int_alert_evaluation AS a
        INNER JOIN transactions AS t ON t.transaction_id = a.transaction_id
        GROUP BY a.transaction_id
    )
    SELECT t.*, a.evaluation_labels
    FROM transactions AS t
    LEFT JOIN alert_labels AS a ON a.transaction_id = t.transaction_id
    ORDER BY t.account_txn_seq
"""


def read_analyst_password() -> str:
    """Return the analyst password; a real environment variable wins over the project .env file."""
    load_dotenv(ENV_PATH, override=False)
    password = os.getenv("APP_ANALYST_DB_PASSWORD")
    if not password:
        raise KeyError("APP_ANALYST_DB_PASSWORD")
    return password


def _fetch_rows(sql: str, params: tuple) -> list[dict]:
    password = read_analyst_password()

    with POSTGRES_CONFIG_PATH.open(encoding="utf-8") as config_file:
        postgres = yaml.safe_load(config_file)["postgres"]

    connection = psycopg2.connect(
        host=postgres["host"],
        port=postgres["port"],
        dbname=postgres["dbname"],
        user="app_analyst",
        password=password,
        options="-c default_transaction_read_only=on",
        connect_timeout=5,
    )
    with closing(connection), connection.cursor(cursor_factory=RealDictCursor) as cursor:
        cursor.execute(sql, params)
        return [dict(row) for row in cursor.fetchall()]


def fetch_overview() -> list[dict]:
    return _fetch_rows(OVERVIEW_SQL, (OVERALL_SCOPE,))


def fetch_scenario_types() -> list[dict]:
    return _fetch_rows(SCENARIO_TYPES_SQL, (FILTER_OPTION_LIMIT + 1,))


def fetch_scenarios(
    scenario_type: str | None = None,
    evaluable: bool | None = None,
    status: str | None = None,
    account_id: str | None = None,
) -> list[dict]:
    return _fetch_rows(
        SCENARIOS_SQL,
        (scenario_type, scenario_type, evaluable, evaluable, account_id, account_id, status, status, ROW_LIMIT + 1),
    )


def fetch_alert_rules() -> list[dict]:
    return _fetch_rows(ALERT_RULES_SQL, (FILTER_OPTION_LIMIT + 1,))


def alert_filter_params(
    rule: str | None, labels: tuple[str, ...], first_only: bool, account_id: str | None = None
) -> tuple:
    """Adapt optional alert filters to the shared SQL predicates."""
    label_array = list(labels) or None
    return rule, rule, label_array, label_array, first_only, account_id, account_id


def fetch_alert_counts(rule: str | None, labels: tuple[str, ...], first_only: bool) -> list[dict]:
    return _fetch_rows(ALERT_COUNTS_SQL, alert_filter_params(rule, labels, first_only))


def fetch_daily_alert_counts(
    rule: str | None, labels: tuple[str, ...], first_only: bool, timezone: str
) -> list[dict]:
    """Count alerts per calendar day in the given time zone."""
    return _fetch_rows(DAILY_ALERT_COUNTS_SQL, (timezone, *alert_filter_params(rule, labels, first_only)))


def fetch_alert_severity_counts(rule: str | None, labels: tuple[str, ...], first_only: bool) -> list[dict]:
    return _fetch_rows(ALERT_SEVERITY_COUNTS_SQL, alert_filter_params(rule, labels, first_only))


def fetch_alerts(
    rule: str | None = None,
    labels: tuple[str, ...] = (),
    first_only: bool = False,
    account_id: str | None = None,
) -> list[dict]:
    return _fetch_rows(ALERTS_SQL, (*alert_filter_params(rule, labels, first_only, account_id), ROW_LIMIT + 1))


def fetch_accounts(search: str, scenarios_only: bool, alerts_only: bool) -> list[dict]:
    search = search.strip()
    return _fetch_rows(ACCOUNTS_SQL, (scenarios_only, alerts_only, search, search, ACCOUNT_LIMIT + 1))


def fetch_timeline(account_id: str, injected_only: bool) -> list[dict]:
    return _fetch_rows(TIMELINE_SQL, (account_id, injected_only, ROW_LIMIT + 1))


def text_or_empty(value: object) -> str:
    """Return a string value, or "" for None, NaN, pd.NA and other non-text cells from pandas."""
    return value if isinstance(value, str) else ""


def timeline_rule_label(rule_ids: object, rule_names: object) -> str | None:
    """Pair rule IDs and readable rule names as in the Grafana timeline."""
    rule_ids = text_or_empty(rule_ids)
    if not rule_ids.strip():
        return None

    names = text_or_empty(rule_names).split(",")
    labels = []
    for index, rule_id in enumerate(rule_ids.split(",")):
        name = names[index] if index < len(names) else ""
        labels.append(f"{rule_id} {name.replace('_', ' ').capitalize()}".rstrip())
    return ", ".join(labels)
