# Scenario ↔ Rule Interaction Matrix

Thresholds, rule metadata and the dormant activation and account takeover windows live in `configs/scenario_config.yml`. Sliding window lengths live in `configs/window_config.yml`.
The same mapping is loaded into dbt as `dbt/aml_platform/seeds/scenario_rule_map.csv`. `tests/test_scenario_rule_map.py` fails if this table, the seed and the config drift apart.

| scenario_type | expected rule | status |
|---|---|---|
| structuring | R-001 Structuring | Implemented |
| smurfing | R-002 Smurfing (`transfer_out` only) | Implemented |
| mule_fan_in | R-003 Mule fan-in | Implemented |
| account_takeover | R-005 Account takeover | Implemented |
| dormant_activation | R-004 Dormant activation | Implemented |
