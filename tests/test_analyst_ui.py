"""Check the analyst UI's SQL and access boundaries without a database."""

import ast
import importlib.util
import re
import sys
from pathlib import Path
from unittest.mock import MagicMock, call

import pandas as pd
import pytest
import yaml
from sqlglot import exp, parse
from sqlglot.optimizer.scope import traverse_scope

from scripts.analyst_ui import navigation, queries, styles

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
ANALYST_UI = SCRIPTS / "analyst_ui"
DBT = ROOT / "dbt" / "aml_platform"
POSTGRES_SQL = ROOT / "postgre_sql_files"
ANALYST_MODELS = {
    "mart_detection_performance",
    "mart_account_timeline",
    "int_scenario_detection",
    "int_alert_evaluation",
    "stg_answer_key",
}


def test_analyst_queries_only_select_from_allowed_models():
    sql_queries = analyst_sql()
    assert sql_queries
    allowed_relations = {f"analytics.{model}" for model in ANALYST_MODELS}

    for name, sql in sql_queries.items():
        # Keep bind positions visible to the parser, including at LIMIT and in array predicates.
        statements = parse(sql.replace("%s", "? "), read="postgres")
        assert len(statements) == 1, name
        statement = statements[0]
        assert isinstance(statement, exp.Select), name
        assert statement.find(exp.DML, exp.DDL, exp.Into, exp.Lock) is None, name
        assert sql.count("%s") == len(list(statement.find_all(exp.Placeholder))) > 0, name
        tables = {
            ".".join(part.name for part in source.parts)
            for scope in traverse_scope(statement)
            for _, source in scope.selected_sources.values()
            if isinstance(source, exp.Table)
        }
        assert tables and tables <= allowed_relations, (name, tables)


def analyst_sql() -> dict[str, str]:
    return {name: sql for name, sql in vars(queries).items() if name.endswith("_SQL")}


def test_analyst_fetches_bind_filters_and_limits(monkeypatch):
    connect = MagicMock()
    cursor = connect.return_value.cursor.return_value.__enter__.return_value
    cursor.fetchall.return_value = []
    monkeypatch.setattr(queries.psycopg2, "connect", connect)
    monkeypatch.setattr(queries, "read_analyst_password", lambda: "fake-password")

    search = "TR-0012_%'"
    account_id = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
    queries.fetch_overview()
    queries.fetch_scenario_types()
    queries.fetch_scenarios("a-type", False, "Not yet evaluable", account_id)
    queries.fetch_alert_rules()
    queries.fetch_alert_counts("R-002", (), True)
    queries.fetch_daily_alert_counts("R-002", ("false_positive",), True, "Europe/Istanbul")
    queries.fetch_alert_severity_counts("R-002", ("false_positive",), True)
    queries.fetch_alerts(labels=("scenario_related", "false_positive"), account_id=account_id)
    queries.fetch_accounts(f" {search} ", True, True)
    queries.fetch_timeline(account_id, True)

    alert_labels = ["scenario_related", "false_positive"]
    row_limit = queries.ROW_LIMIT + 1
    option_limit = queries.FILTER_OPTION_LIMIT + 1
    executions = cursor.execute.call_args_list
    assert executions == [
        call(queries.OVERVIEW_SQL, ("overall",)),
        call(queries.SCENARIO_TYPES_SQL, (option_limit,)),
        call(queries.SCENARIOS_SQL, ("a-type", "a-type", False, False, account_id, account_id,
                                   "Not yet evaluable", "Not yet evaluable", row_limit)),
        call(queries.ALERT_RULES_SQL, (option_limit,)),
        call(queries.ALERT_COUNTS_SQL, ("R-002", "R-002", None, None, True, None, None)),
        call(queries.DAILY_ALERT_COUNTS_SQL, ("Europe/Istanbul", "R-002", "R-002", ["false_positive"], ["false_positive"],
                                              True, None, None)),
        call(queries.ALERT_SEVERITY_COUNTS_SQL, ("R-002", "R-002", ["false_positive"], ["false_positive"], True, None, None)),
        call(queries.ALERTS_SQL, (None, None, alert_labels, alert_labels, False, account_id, account_id, row_limit)),
        call(queries.ACCOUNTS_SQL, (True, True, search, search, queries.ACCOUNT_LIMIT + 1)),
        call(queries.TIMELINE_SQL, (account_id, True, row_limit)),
    ]
    assert {execution.args[0] for execution in executions} == set(analyst_sql().values())
    assert all(sql.count("%s") == len(params) for (sql, params), _ in executions)
    assert all(connection.kwargs["user"] == "app_analyst" for connection in connect.call_args_list)
    assert all(connection.kwargs["options"] == "-c default_transaction_read_only=on"
               for connection in connect.call_args_list)


@pytest.mark.parametrize(
    ("rule_ids", "rule_names", "label"),
    [
        (None, None, None),
        ("R-002", "LARGE_CASH_DEPOSIT", "R-002 Large cash deposit"),
        ("R-002,R-010", "LARGE_CASH_DEPOSIT,rapid_transfer", "R-002 Large cash deposit, R-010 Rapid transfer"),
        ("R-002,R-010", "LARGE_CASH_DEPOSIT", "R-002 Large cash deposit, R-010"),
        ("R-002", None, "R-002"),
        # pandas 3 string columns hold missing values as NaN (float), not None.
        (float("nan"), float("nan"), None),
        (pd.NA, pd.NA, None),
        ("", "", None),
        ("R-002", float("nan"), "R-002"),
    ],
)
def test_timeline_rule_label(rule_ids, rule_names, label):
    assert queries.timeline_rule_label(rule_ids, rule_names) == label


def test_timeline_rule_labels_from_a_frame_with_missing_alerts():
    frame = pd.DataFrame([
        {"alert_rule_ids": None, "alert_rule_names": None},
        {"alert_rule_ids": "R-002", "alert_rule_names": "smurfing"},
    ])
    labels = [
        queries.timeline_rule_label(ids, names)
        for ids, names in zip(frame["alert_rule_ids"], frame["alert_rule_names"])
    ]
    assert labels == [None, "R-002 Smurfing"]


@pytest.mark.parametrize(
    ("label", "style"),
    [
        ("true_positive", styles.GREEN_CELL_STYLE),
        ("false_positive", styles.RED_CELL_STYLE),
        ("scenario_related", ""),
        ("cross_rule", ""),
        (None, ""),
        (float("nan"), ""),
    ],
)
def test_label_cell_style(label, style):
    assert styles.label_cell_style(label) == style


@pytest.mark.parametrize(
    ("severity", "style"),
    [
        ("low", styles.GREEN_CELL_STYLE),
        ("medium", styles.ORANGE_CELL_STYLE),
        ("HIGH", styles.RED_CELL_STYLE),
        ("unknown", ""),
        (None, ""),
        (float("nan"), ""),
    ],
)
def test_severity_style(severity, style):
    assert styles.severity_style(severity) == style


@pytest.mark.parametrize(
    ("latency_ms", "style"),
    [
        (styles.LATENCY_WARN_MS - 1, ""),
        (styles.LATENCY_WARN_MS, styles.ORANGE_CELL_STYLE),
        (styles.LATENCY_CRIT_MS - 1, styles.ORANGE_CELL_STYLE),
        (styles.LATENCY_CRIT_MS, styles.RED_CELL_STYLE),
        (None, ""),
        (float("nan"), ""),
    ],
)
def test_latency_style(latency_ms, style):
    assert styles.latency_style(latency_ms) == style


def test_only_alert_label_severity_and_latency_cells_are_coloured():
    frame = pd.DataFrame([
        {"evaluation_label": "true_positive", "severity": "high", "detection_latency_ms": 10, "rule_id": "R-002"},
        {"evaluation_label": "false_positive", "severity": None, "detection_latency_ms": 120, "rule_id": "R-001"},
        {"evaluation_label": "scenario_related", "severity": "low", "detection_latency_ms": 60, "rule_id": "R-003"},
    ])
    cells = styles.highlight_alerts(frame)
    assert cells.loc[0].tolist() == [styles.GREEN_CELL_STYLE, styles.RED_CELL_STYLE, "", ""]
    assert cells.loc[1].tolist() == [styles.RED_CELL_STYLE, "", styles.RED_CELL_STYLE, ""]
    assert cells.loc[2].tolist() == ["", styles.GREEN_CELL_STYLE, styles.ORANGE_CELL_STYLE, ""]


ACCOUNT_ID = "cdf24cfb-7f30-a24a-8953-25526ad50ddb"


@pytest.mark.parametrize(
    ("params", "state"),
    [
        ({"tab": "Account", "account": ACCOUNT_ID}, ("Account", ACCOUNT_ID)),
        ({"tab": "account", "account": ACCOUNT_ID.upper()}, ("Account", ACCOUNT_ID)),
        ({"tab": ["Alerts", "Scenarios"]}, ("Scenarios", None)),
        ({"tab": "Nope", "account": "1' OR '1'='1"}, (None, None)),
        ({"account": ""}, (None, None)),
        ({}, (None, None)),
    ],
)
def test_parse_url_state(params, state):
    assert navigation.parse_url_state(params) == state


@pytest.mark.parametrize(
    ("tab", "account_id", "params"),
    [
        ("Account", ACCOUNT_ID, {"tab": "Account", "account": ACCOUNT_ID}),
        ("Account", None, {"tab": "Account"}),
        ("Alerts", ACCOUNT_ID, {"tab": "Alerts"}),
        ("Nope", ACCOUNT_ID, {}),
    ],
)
def test_url_params(tab, account_id, params):
    assert navigation.url_params(tab, account_id) == params


@pytest.mark.parametrize(
    ("rule", "labels", "first_only", "expected_labels"),
    [(None, (), False, None), ("R-002", ("false_positive", "scenario_related"), True,
                              ["false_positive", "scenario_related"])],
)
def test_alert_filter_params(rule, labels, first_only, expected_labels):
    assert queries.alert_filter_params(rule, labels, first_only) == (
        rule, rule, expected_labels, expected_labels, first_only, None, None,
    )


def imported_names(path: Path) -> set[str]:
    names = set()
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            names.update(part for alias in node.names for part in alias.name.split("."))
        if isinstance(node, ast.ImportFrom) and node.module:
            names.update(node.module.split("."))
    return names


def test_analyst_ui_and_pipeline_imports_stay_separate():
    detector_sources = list((SCRIPTS / "detector").rglob("*.py"))
    pipeline_sources = [
        *detector_sources,
        *(SCRIPTS / "consumer").rglob("*.py"),
        *(SCRIPTS / "producer").rglob("*.py"),
        SCRIPTS / "simulator" / "txn_consumer.py",
        SCRIPTS / "simulator" / "txn_producer.py",
    ]
    for path in pipeline_sources:
        assert "analyst_ui" not in imported_names(path), path

    detector_modules = {"detector", *(path.stem for path in detector_sources if path.stem != "__init__")}
    for path in ANALYST_UI.rglob("*.py"):
        assert detector_modules.isdisjoint(imported_names(path)), path


def test_dbt_grants_keep_row_level_ground_truth_with_the_analyst():
    project = yaml.safe_load((DBT / "dbt_project.yml").read_text(encoding="utf-8"))
    models = project["models"]
    config = models["aml_platform"]
    analyst_models = set()

    for path in (DBT / "models").rglob("*.sql"):
        layer = path.relative_to(DBT / "models").parts[0]
        model_config = config.get(layer, {})
        readers = set()
        for level in (models, config, model_config, model_config.get(path.stem, {})):
            grants = level.get("+grants", {})
            if "select" in grants:
                readers = set(grants["select"])
            readers.update(grants.get("+select", []))

        assert ("app_grafana" in readers) == (layer == "marts"), path
        if "app_analyst" in readers:
            analyst_models.add(path.stem)

    assert analyst_models == ANALYST_MODELS

    # The project YAML is the sole grant configuration for these roles.
    for path in (DBT / "models").rglob("*"):
        if path.suffix in {".sql", ".yml", ".yaml"}:
            assert not re.search(r"\bapp_(?:grafana|analyst)\b", path.read_text(encoding="utf-8")), path


def test_analyst_login_and_analytics_access_are_provisioned():
    password_script = ast.parse((SCRIPTS / "postgres" / "set_role_passwords.py").read_text(encoding="utf-8"))
    roles = next(
        ast.literal_eval(node.value)
        for node in ast.walk(password_script)
        if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id == "roles" for target in node.targets)
    )
    assert "app_analyst" in roles

    for filename in ("01_init_schema.sql", "03_analyst_access.sql"):
        sql = (POSTGRES_SQL / filename).read_text(encoding="utf-8")
        sql = re.sub(r"/\*.*?\*/|--[^\n]*", "", sql, flags=re.DOTALL).lower()
        assert re.search(r"\bcreate\s+role\s+app_analyst\s+login\s*;", sql), filename
        assert re.search(r"\brevoke\s+all\s+on\s+public\.answer_key\s+from\s+app_analyst\s*;", sql), filename
        grants = {" ".join(grant.split()) for grant in re.findall(r"\bgrant\b[^;]+;", sql)}
        analyst_grants = {grant for grant in grants if re.search(r"\bapp_analyst\b", grant)}
        assert analyst_grants == {"grant usage on schema analytics to app_analyst;"}, filename


def test_analyst_password_is_read_from_env_file_and_real_env_wins(tmp_path, monkeypatch):
    env_file = tmp_path / ".env"
    env_file.write_text("APP_ANALYST_DB_PASSWORD=from-file\n", encoding="utf-8")
    monkeypatch.setattr(queries, "ENV_PATH", env_file)

    monkeypatch.delenv("APP_ANALYST_DB_PASSWORD", raising=False)
    assert queries.read_analyst_password() == "from-file"

    monkeypatch.setenv("APP_ANALYST_DB_PASSWORD", "from-env")
    assert queries.read_analyst_password() == "from-env"

    monkeypatch.delenv("APP_ANALYST_DB_PASSWORD", raising=False)
    env_file.write_text("", encoding="utf-8")
    with pytest.raises(KeyError):
        queries.read_analyst_password()


def app_without_streamlit(monkeypatch):
    """Load app.py against a stand-in for Streamlit, so these checks also run where Streamlit is not installed."""
    fake_st = MagicMock(name="streamlit")
    fake_st.cache_data.return_value = lambda function: function
    fake_st.context.timezone = None
    fake_st.columns.side_effect = lambda spec, **_: [fake_st] * (spec if isinstance(spec, int) else len(spec))
    monkeypatch.setitem(sys.modules, "streamlit", fake_st)
    module_spec = importlib.util.spec_from_file_location("scripts.analyst_ui._chart_probe", ANALYST_UI / "app.py")
    app = importlib.util.module_from_spec(module_spec)
    module_spec.loader.exec_module(app)
    return app, fake_st


def charts_rendered_without_streamlit(monkeypatch) -> list[dict]:
    """Run every chart path of the app and return the Vega-Lite specs."""
    app, fake_st = app_without_streamlit(monkeypatch)

    app.render_overview_charts(pd.DataFrame([
        {
            "rule_id": rule, "scenarios_evaluated": 4, "scenarios_detected": detected,
            **dict.fromkeys(app.RATE_LABELS, 0.75), **dict.fromkeys(app.LATENCY_COLUMNS, 40.0),
        }
        for rule, detected in (("R-001", 3), ("R-002", 4))
    ]))
    injected_at = pd.Timestamp("2026-01-01 10:00", tz="UTC")
    app.render_scenario_charts(pd.DataFrame([
        {
            "scenario_type": "structuring", "status": status, "first_detection_latency_ms": latency,
            "first_injected_at": injected_at, "scenario_id": "s", "account_id": "a",
        }
        for status, latency in (("Detected", 30.0), ("Missed", None))
    ]))
    counts = [{"rule_id": "R-001", "evaluation_label": "true_positive", "alert_count": 2}]
    monkeypatch.setattr(app, "load_alert_severity_counts", lambda *_: [
        {"rule_id": "R-001", "severity": "high", "alert_count": 2},
    ])
    monkeypatch.setattr(app, "load_daily_alert_counts", lambda *_, **__: [
        {"event_day": "2026-01-01", "evaluation_label": "true_positive", "alert_count": 2},
    ])
    app.render_alert_charts(None, (), False, counts)
    app.render_timeline_charts(pd.DataFrame([
        {
            "account_txn_seq": seq, "event_time": injected_at, "txn_type": "transfer_out", "channel": "web",
            "amount": 10.5, "evaluation_labels": None, "scenario_id": scenario_id, "rule": rule,
        }
        for seq, scenario_id, rule in ((1, None, None), (2, "abc", "R-001"))
    ]))
    return [chart.args[1] for chart in fake_st.vega_lite_chart.call_args_list]


def test_chart_padding_and_autosize_are_objects(monkeypatch):
    specs = charts_rendered_without_streamlit(monkeypatch)
    # Overview 3, Scenarios 3, Alerts 3, Account 4 (type/channel is two charts).
    assert len(specs) == 13
    for spec in specs:
        # Streamlit's frontend assigns spec.padding.bottom; a number there raises a TypeError in the browser.
        for key in ("padding", "autosize"):
            assert isinstance(spec.get(key, {}), dict), (key, spec.get(key))


@pytest.mark.parametrize(
    ("browser_timezone", "expected"),
    [
        ("Europe/Istanbul", "2026-01-02 01:30:00"),
        ("America/New_York", "2026-01-01 17:30:00"),
        ("UTC", "2026-01-01 22:30:00"),
        # Missing or unknown browser zones fall back to Europe/Istanbul.
        (None, "2026-01-02 01:30:00"),
        ("", "2026-01-02 01:30:00"),
        ("Not/AZone", "2026-01-02 01:30:00"),
        ("../UTC", "2026-01-02 01:30:00"),
    ],
)
def test_times_are_shown_in_local_time_without_offset_or_microseconds(monkeypatch, browser_timezone, expected):
    app, fake_st = app_without_streamlit(monkeypatch)
    fake_st.context.timezone = browser_timezone
    instant = pd.Timestamp("2026-01-01T22:30:00.124516Z")
    assert app.local_text(instant.to_pydatetime()) == expected
    texts = app.local_text_column(pd.Series([instant, None]))
    assert texts[0] == expected
    assert pd.isna(texts[1])


def test_datetime_columns_follow_the_browser_timezone_at_run_time(monkeypatch):
    app, fake_st = app_without_streamlit(monkeypatch)
    datetime_column = fake_st.column_config.DatetimeColumn
    for browser_timezone, expected in (("America/New_York", "America/New_York"), (None, "Europe/Istanbul")):
        fake_st.context.timezone = browser_timezone
        datetime_column.reset_mock()
        app.scenario_columns()
        app.alert_columns()
        assert datetime_column.call_count == 5
        for column in datetime_column.call_args_list:
            assert column.kwargs == {"format": "YYYY-MM-DD HH:mm:ss", "timezone": expected}


def test_daily_alert_chart_groups_by_the_browser_timezone(monkeypatch):
    app, fake_st = app_without_streamlit(monkeypatch)
    fake_st.context.timezone = "America/New_York"
    load_daily = MagicMock(return_value=[])
    monkeypatch.setattr(app, "load_daily_alert_counts", load_daily)
    monkeypatch.setattr(app, "load_alert_severity_counts", lambda *_: [])
    app.render_alert_charts("R-001", (), True, [
        {"rule_id": "R-001", "evaluation_label": "true_positive", "alert_count": 2},
    ])
    load_daily.assert_called_once_with("R-001", (), True, timezone="America/New_York")
