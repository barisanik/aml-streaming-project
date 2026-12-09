"""Checks the account detail dashboard without a running Grafana or database."""

import json
import re
from itertools import combinations
from pathlib import Path

import pytest
from sqlglot import exp, parse
from sqlglot.optimizer.scope import traverse_scope

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DASHBOARD_PATH = PROJECT_ROOT / "grafana" / "dashboards" / "aml_account_detail.json"
DATASOURCE = {"type": "grafana-postgresql-datasource", "uid": "aml-postgres"}
ACCOUNT_MARTS = {"analytics.mart_account_timeline", "analytics.mart_account_risk_score"}
FORBIDDEN_REFERENCES = (
    "answer_key",
    "stg_answer_key",
    "int_scenario_detection",
    "int_alert_evaluation",
    "mart_detection_performance",
    "scenario_id",
    "scenario_type",
    "raw.",
)
PANEL_HEADINGS = {
    "Transactions": ["Transactions"],
    "Alert transactions": ["Alert transactions"],
    "Distinct rules": ["Distinct rules"],
    "First txn": ["First txn (simulated)"],
    "Last txn": ["Last txn (simulated)"],
    "Longest gap": ["Longest gap"],
    "Risk band / score": ["Risk band and score"],
    "Amount by transaction order": ["Seq", "Alert transaction", "Normal transaction"],
    "Timeline": [
        "Seq", "Event time (simulated)", "Transaction type", "Channel", "Amount", "Currency",
        "City", "Country", "Device", "Previous device", "Days since previous txn", "Device changed",
        "New device", "City changed", "Country changed", "New country", "Rule", "Severity",
        "First alert time (real clock)",
    ],
    "Alerts for this account": [
        "Rule", "Severity", "Alert count", "Event time (simulated)", "First alert time (real clock)",
        "Transaction type", "Channel", "Amount", "Currency", "Country", "New device", "New country",
        "Days since previous txn",
    ],
    "Channel mix": ["Channel", "Transaction count"],
    "Transaction type mix": ["Transaction type", "Transaction count"],
    "Countries and devices seen": ["Kind", "Value", "First seen at txn #", "Transaction count"],
}


@pytest.fixture(scope="module")
def dashboard() -> dict:
    return json.loads(DASHBOARD_PATH.read_text(encoding="utf-8"))


def dashboard_queries(dashboard: dict):
    for variable in dashboard["templating"]["list"]:
        if variable["type"] == "query":
            yield variable["name"], variable["query"]
    for panel in dashboard["panels"]:
        for target in panel["targets"]:
            yield panel["title"], target["rawSql"]


def parse_query(name: str, query: str) -> exp.Query:
    # Parse SQL after substituting representative Grafana variable values.
    sql = query.replace("${account_search:sqlstring}", "'a'").replace(
        "${account_id:sqlstring}", "'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa'"
    )
    statements = parse(sql, read="postgres")
    assert len(statements) == 1, name
    statement = statements[0]
    assert isinstance(statement, exp.Query), name
    return statement


def test_dashboard_identity_and_settings(dashboard):
    assert dashboard["uid"] == "aml-account-detail"
    assert dashboard["title"] == "AML Account Detail"
    assert dashboard["editable"] is False
    assert dashboard["schemaVersion"] == 39
    assert dashboard["tags"] == ["aml", "account"]
    assert dashboard["timezone"] == "utc"
    assert dashboard["timepicker"]["hidden"] is True
    assert dashboard["refresh"] == ""


def test_panels_and_variables_use_aml_postgres(dashboard):
    for variable in dashboard["templating"]["list"]:
        assert variable["datasource"] == DATASOURCE, variable["name"]
    assert dashboard["panels"]
    for panel in dashboard["panels"]:
        assert panel["datasource"] == DATASOURCE, panel["title"]
        assert panel["targets"], panel["title"]
        for target in panel["targets"]:
            assert target["datasource"] == DATASOURCE, panel["title"]
            assert target["editorMode"] == "code", panel["title"]
            assert target["format"] == "table", panel["title"]
            assert target["rawQuery"] is True, panel["title"]


def test_account_selector_depends_on_optional_search(dashboard):
    variables = {variable["name"]: variable for variable in dashboard["templating"]["list"]}
    search = variables["account_search"]
    assert search["type"] == "textbox"
    assert search["query"] == search["current"]["value"] == ""

    account = variables["account_id"]
    assert account["type"] == "query"
    assert account["refresh"] == 1
    assert account["includeAll"] is False
    assert account["multi"] is False
    assert "${account_search:sqlstring}" in account["query"]
    assert account["definition"] == account["query"]


def test_account_selector_returns_label_and_uuid(dashboard):
    query = next(query for name, query in dashboard_queries(dashboard) if name == "account_id")
    statement = parse_query("account_id", query)
    assert statement.named_selects == ["__text", "__value"]
    assert statement.selects[0].this.name == "label"
    assert statement.selects[1].this.this.name == "account_id"
    assert statement.args["limit"].expression.this == "500"
    assert len(list(statement.find_all(exp.ILike))) == 1
    assert len(list(statement.find_all(exp.Like))) == 1
    assert sum(table.name == "mart_account_timeline" for table in statement.find_all(exp.Table)) == 1


def test_dashboard_does_not_use_the_grafana_time_range(dashboard):
    assert all(panel["type"] != "timeseries" for panel in dashboard["panels"])
    for name, query in dashboard_queries(dashboard):
        assert not re.search(r"\$__time(?:Filter|Group)", query, re.IGNORECASE), name


def test_dashboard_has_no_ground_truth_references():
    dashboard_json = DASHBOARD_PATH.read_text(encoding="utf-8").lower()
    for reference in FORBIDDEN_REFERENCES:
        assert reference not in dashboard_json, reference


def test_queries_only_read_account_marts(dashboard):
    for name, query in dashboard_queries(dashboard):
        statement = parse_query(name, query)
        # A CTE reference resolves to a scope, while a physical relation resolves to a table.
        tables = {
            ".".join(part.name for part in source.parts)
            for scope in traverse_scope(statement)
            for _, source in scope.selected_sources.values()
            if isinstance(source, exp.Table)
        }
        assert tables and tables <= ACCOUNT_MARTS, (name, tables)


def test_panel_queries_use_readable_headings(dashboard):
    assert {panel["title"] for panel in dashboard["panels"]} == PANEL_HEADINGS.keys()
    for panel in dashboard["panels"]:
        title = panel["title"]
        for target in panel["targets"]:
            statement = parse_query(title, target["rawSql"])
            assert statement.named_selects == PANEL_HEADINGS[title], title
            assert all(isinstance(field, exp.Alias) for field in statement.selects), title


def test_panel_options_and_overrides_match_query_headings(dashboard):
    for panel in dashboard["panels"]:
        title = panel["title"]
        headings = PANEL_HEADINGS[title]
        options = panel["options"]
        field_filter = options.get("reduceOptions", {}).get("fields")
        if field_filter:
            assert any(re.search(field_filter[1:-1], heading) for heading in headings), title
        if "xField" in options:
            assert options["xField"] in headings, title
        for sort in options.get("sortBy", []):
            assert sort["displayName"] in headings, title
        for override in panel["fieldConfig"]["overrides"]:
            matcher = override["matcher"]
            if matcher["id"] == "byName":
                assert matcher["options"] in headings, title
            elif matcher["id"] == "byRegexp":
                assert any(re.search(matcher["options"][1:-1], heading) for heading in headings), title


def test_amount_is_numeric_with_separate_currency_and_grafana_locale_format(dashboard):
    queries = dict(dashboard_queries(dashboard))
    for title in ("Timeline", "Alerts for this account"):
        statement = parse_query(title, queries[title])
        columns = {field.alias: field.this for field in statement.selects}
        assert columns["Amount"] == exp.column("amount")
        assert columns["Currency"] == exp.column("currency")
        panel = next(p for p in dashboard["panels"] if p["title"] == title)
        override = next(o for o in panel["fieldConfig"]["overrides"] if o["matcher"]["options"] == "Amount")
        props = {p["id"]: p["value"] for p in override["properties"]}
        assert props["unit"] == "locale"
        assert props["decimals"] == 2


def test_account_selector_sorted_by_country_then_label(dashboard):
    query = next(v for v in dashboard["templating"]["list"] if v["name"] == "account_id")["query"]
    assert 'ORDER BY country_key COLLATE "C"' in query


@pytest.mark.parametrize("title", ["Timeline", "Alerts for this account"])
def test_rule_heading_displays_ids_and_names(dashboard, title):
    statement = parse_query(title, dict(dashboard_queries(dashboard))[title])
    rule = next(field.this for field in statement.selects if field.alias == "Rule")
    columns = {column.name for column in rule.find_all(exp.Column)}
    assert {"alert_rule_ids", "alert_rule_names"} <= columns


def test_each_panel_query_filters_by_account(dashboard):
    account_filter = re.compile(r"\baccount_id\s*=\s*NULLIF\(\$\{account_id:sqlstring\},\s*''\)::uuid")
    for panel in dashboard["panels"]:
        for target in panel["targets"]:
            assert account_filter.search(target["rawSql"]), panel["title"]


def test_panel_ids_are_unique_and_grid_positions_do_not_overlap(dashboard):
    panels = dashboard["panels"]
    assert len({panel["id"] for panel in panels}) == len(panels)

    for panel in panels:
        grid = panel["gridPos"]
        assert 0 <= grid["x"] < grid["x"] + grid["w"] <= 24, panel["title"]
        assert grid["y"] >= 0 and grid["h"] > 0, panel["title"]

    for first, second in combinations(panels, 2):
        a, b = first["gridPos"], second["gridPos"]
        overlaps_x = a["x"] < b["x"] + b["w"] and b["x"] < a["x"] + a["w"]
        overlaps_y = a["y"] < b["y"] + b["h"] and b["y"] < a["y"] + a["h"]
        assert not (overlaps_x and overlaps_y), (first["title"], second["title"])
