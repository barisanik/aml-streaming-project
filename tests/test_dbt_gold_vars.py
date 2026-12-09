# tests/test_dbt_gold_vars.py
"""
Keeps the risk score vars in dbt_project.yml in sync with configs/scenario_config.yml
and the Severity enum, and checks that the gold models are wired as expected.
"""

import sys
from pathlib import Path

import pytest
import yaml

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DBT_PROJECT_DIR = PROJECT_ROOT / "dbt" / "aml_platform"
DBT_PROJECT_PATH = DBT_PROJECT_DIR / "dbt_project.yml"
MARTS_DIR = DBT_PROJECT_DIR / "models" / "marts"
SCENARIO_CONFIG_PATH = PROJECT_ROOT / "configs" / "scenario_config.yml"

sys.path.insert(0, str(PROJECT_ROOT / "shared"))

from schemas import Severity

GOLD_MODELS = [
    "mart_account_risk_score",
    "mart_daily_alert_summary",
    "mart_hourly_transaction_volume",
    "mart_account_timeline",
]
INCREMENTAL_GOLD_MODELS = ["mart_daily_alert_summary", "mart_hourly_transaction_volume"]


def load_dbt_vars() -> dict:
    with open(DBT_PROJECT_PATH, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)["vars"]

def load_scenario_types() -> dict:
    with open(SCENARIO_CONFIG_PATH, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)["scenario_types"]

def load_marts_schema() -> dict:
    with open(MARTS_DIR / "schema.yml", "r", encoding="utf-8") as f:
        return {model["name"]: model for model in yaml.safe_load(f)["models"]}


def test_every_configured_rule_has_a_risk_weight():
    rule_weights = load_dbt_vars()["risk_rule_weights"]
    configured_rules = {scenario["rule_id"] for scenario in load_scenario_types().values()}
    assert configured_rules <= set(rule_weights)

def test_risk_weights_have_no_unknown_rules():
    rule_weights = load_dbt_vars()["risk_rule_weights"]
    configured_rules = {scenario["rule_id"] for scenario in load_scenario_types().values()}
    assert set(rule_weights) <= configured_rules

def test_severity_weights_cover_severity_enum():
    severity_weights = load_dbt_vars()["risk_severity_weights"]
    assert set(severity_weights) == {s.value for s in Severity}

def test_severity_weights_increase_with_severity():
    w = load_dbt_vars()["risk_severity_weights"]
    assert 0 < w["low"] < w["medium"] < w["high"]

def test_risk_weights_are_positive_numbers():
    dbt_vars = load_dbt_vars()
    weights = [*dbt_vars["risk_rule_weights"].values(), dbt_vars["risk_default_rule_weight"]]
    for weight in weights:
        assert isinstance(weight, (int, float)) and weight > 0

def test_risk_window_and_cap_are_positive_integers():
    dbt_vars = load_dbt_vars()
    for name in ("risk_lookback_days", "risk_trigger_cap"):
        assert isinstance(dbt_vars[name], int) and dbt_vars[name] > 0

def test_risk_band_thresholds_are_ordered():
    bands = load_dbt_vars()["risk_band_thresholds"]
    assert set(bands) == {"medium", "high"}
    assert 0 < bands["medium"] < bands["high"]

def test_single_trigger_of_a_full_weight_rule_reaches_medium_band():
    """One medium severity structuring or mule fan-in trigger should already be worth a look."""
    dbt_vars = load_dbt_vars()
    medium = dbt_vars["risk_severity_weights"]["medium"]
    for rule_id in ("R-001", "R-003"):
        assert dbt_vars["risk_rule_weights"][rule_id] * medium >= dbt_vars["risk_band_thresholds"]["medium"]

def test_capped_noisy_rule_alone_stays_below_high_band():
    """The cap keeps a rule with organic false positives (R-002) from pushing an account to high on its own."""
    dbt_vars = load_dbt_vars()
    smurfing_severity = load_scenario_types()["smurfing"]["severity"]
    max_points = (
        dbt_vars["risk_trigger_cap"]
        * dbt_vars["risk_rule_weights"]["R-002"]
        * dbt_vars["risk_severity_weights"][smurfing_severity]
    )
    assert max_points < dbt_vars["risk_band_thresholds"]["high"]

@pytest.mark.parametrize("model", GOLD_MODELS)
def test_gold_model_has_sql_and_schema_entry(model):
    assert (MARTS_DIR / f"{model}.sql").is_file()
    schema = load_marts_schema()
    assert model in schema
    assert schema[model].get("description")

@pytest.mark.parametrize("model", INCREMENTAL_GOLD_MODELS)
def test_incremental_gold_model_uses_merge_with_watermark(model):
    sql = (MARTS_DIR / f"{model}.sql").read_text(encoding="utf-8")
    assert "materialized='incremental'" in sql
    assert "incremental_strategy='merge'" in sql
    assert "MAX(last_inserted_at)" in sql
    assert "'-infinity'::timestamptz" in sql

def test_gold_models_do_not_read_answer_key_data():
    """Marts are readable by app_grafana, so they must not expose row level ground truth."""
    forbidden = ("stg_answer_key", "answer_key", "int_alert_evaluation", "int_scenario_detection")
    for model in GOLD_MODELS:
        sql = (MARTS_DIR / f"{model}.sql").read_text(encoding="utf-8")
        for name in forbidden:
            assert name not in sql, f"{model} references {name}"
