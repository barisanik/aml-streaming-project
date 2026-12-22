"""Run from the repository root with Streamlit."""

from functools import partial
from zoneinfo import ZoneInfo

import pandas as pd
import psycopg2
import streamlit as st
import yaml
from pandas.io.formats.style import Styler

if __package__:
    from . import navigation, queries, styles
else:
    import navigation
    import queries
    import styles

CACHE_TTL_SECONDS = 30
DATA_ERRORS = (psycopg2.Error, OSError, KeyError, yaml.YAMLError)
TAB_KEY = "analyst_tab"
URL_LOADED_KEY = "url_state_loaded"
FILTER_KEYS = (
    "overview_filter", "scenario_type", "scenario_evaluable", "scenario_status",
    "alert_rule", "alert_labels", "alert_first_only",
    "account_search", "accounts_with_scenarios", "accounts_with_alerts",
    "account_scenario_status", "account_alert_label", "injected_only",
)
RATE_LABELS = {
    "recall": "Recall",
    "recall_related": "Recall Related",
    "precision_strict": "Precision Strict",
    "precision_related": "Precision Related",
    "precision_detections": "Precision Detections",
}
RULE_COLORS = {
    "R-001": ("#3b73cb", "#bfdbfe"),
    "R-002": ("#0f827f", "#99f6e4"),
    "R-003": ("#8054cc", "#ddd6fe"),
    "R-004": ("#926b57", "#e7d4c6"),
    "R-005": ("#ad4588", "#fbcfe8"),
}
DEFAULT_RULE_COLORS = ("#475569", styles.GRAY_FILL)
RULE_IDENTITY_COLORS = {rule: pair[0] for rule, pair in RULE_COLORS.items()}
SCENARIO_RULES = {
    "structuring": "R-001",
    "smurfing": "R-002",
    "mule_fan_in": "R-003",
    "dormant_activation": "R-004",
    "account_takeover": "R-005",
}
SCENARIO_COLORS = {scenario: RULE_IDENTITY_COLORS[rule] for scenario, rule in SCENARIO_RULES.items()}
ALERT_LABEL_COLORS = {
    "true_positive": "#22a06b",
    "scenario_related": "#bd8522",
    "cross_rule": "#7185a3",
    "false_positive": "#df6471",
}
STATUS_COLORS = {
    "Detected": styles.GREEN_FILL, "Missed": styles.RED_FILL, "Not yet evaluable": styles.GRAY_FILL,
}
SEVERITY_COLORS = {"low": styles.GREEN_FILL, "medium": styles.ORANGE_FILL, "high": styles.RED_FILL}
INJECTION_COLORS = {"Injected": "#fca5a5", "Normal": styles.GRAY_FILL}
CHANNEL_COLORS = {"atm": "#60a5fa", "branch": "#a78bfa", "mobile": "#2dd4bf", "web": "#94a3b8"}
COMPACT_CHART = {
    "height": 320,
    "config": {
        "axisX": {"labelOverlap": "greedy"},
        "legend": {
            "orient": "bottom",
            "columns": {"expr": "width >= 280 ? 2 : 1"},
            "padding": 4,
            "columnPadding": 8,
            "labelPadding": 4,
            "labelLimit": {"expr": "max(1, min(112, width - 24))"},
            "titleLimit": {"expr": "max(1, width - 8)"},
        },
    },
}
LATENCY_COLUMNS = {
    "p50_detection_latency_ms": "p50",
    "p95_detection_latency_ms": "p95",
}
PERCENTILE_COLORS = {"p50": "#60a5fa", "p95": "#315d9d"}
P50_THRESHOLDS = {styles.P50_WARN_MS: "p50 warning", styles.P50_CRIT_MS: "p50 critical"}
TIMELINE_CHECKBOX_COLUMNS = ["device_changed", "is_new_device", "city_changed", "country_changed", "is_new_country"]
SIMULATED_TIME_TITLE = "Event Time (Simulated)"
DATETIME_FORMAT = "YYYY-MM-DD HH:mm:ss"
TIME_TEXT_FORMAT = "%Y-%m-%d %H:%M:%S"
DEFAULT_TIMEZONE = "Europe/Istanbul"


def local_timezone() -> str:
    """Return the browser's time zone, as used by the chart axes, or the default when it is missing or unknown."""
    name = st.context.timezone
    try:
        return ZoneInfo(name).key if name else DEFAULT_TIMEZONE
    except (KeyError, ValueError, OSError):
        return DEFAULT_TIMEZONE


def local_datetime_column(label: str):
    """Show stored instants in local time to the second, without an offset suffix."""
    return st.column_config.DatetimeColumn(label, format=DATETIME_FORMAT, timezone=local_timezone())


def scenario_columns() -> dict:
    return {
        "status": "Status",
        "scenario_type": "Scenario Type",
        "expected_rule_id": "Expected Rule",
        "is_evaluable": "Evaluable",
        "is_detected": "Detected (Strict)",
        "is_detected_related": "Detected (Related)",
        "injected_transaction_count": "Injected Transactions",
        "stored_transaction_count": "Stored Transactions",
        "first_injected_at": local_datetime_column("First Injection (Simulated)"),
        "last_injected_at": local_datetime_column("Last Injection (Simulated)"),
        "first_alert_time": local_datetime_column("First Alert Time (Real Clock)"),
        "first_detection_latency_ms": "First Trigger Latency (ms)",
        "scenario_id": "Scenario ID",
        "account_id": "Account ID",
    }


def alert_columns() -> dict:
    return {
        "evaluation_label": "Evaluation Label",
        "rule_id": "Rule",
        "rule_name": "Rule Name",
        "severity": "Severity",
        "is_first_trigger": "First Trigger",
        # Explicit so styled tables use it too instead of the Styler text with offset and microseconds.
        "event_time": local_datetime_column(SIMULATED_TIME_TITLE),
        "alert_time": local_datetime_column("Alert Time (Real Clock)"),
        "detection_latency_ms": "Trigger Latency (ms)",
        "matched_scenario_id": "Matched Scenario ID",
        "account_id": "Account ID",
        "transaction_id": "Transaction ID",
        "alert_id": "Alert ID",
    }


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner="Loading detection performance…")
def load_overview() -> list[dict]:
    return queries.fetch_overview()


cache_rows = st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner="Loading analyst data…")
load_scenario_types = cache_rows(queries.fetch_scenario_types)
load_scenarios = cache_rows(queries.fetch_scenarios)
load_alert_rules = cache_rows(queries.fetch_alert_rules)
load_alert_counts = cache_rows(queries.fetch_alert_counts)
load_daily_alert_counts = cache_rows(queries.fetch_daily_alert_counts)
load_alert_severity_counts = cache_rows(queries.fetch_alert_severity_counts)
load_alerts = cache_rows(queries.fetch_alerts)
load_accounts = cache_rows(queries.fetch_accounts)
load_timeline = cache_rows(queries.fetch_timeline)


def local_text(value: object) -> str:
    return pd.to_datetime(value, utc=True).tz_convert(local_timezone()).strftime(TIME_TEXT_FORMAT)


def local_text_column(values: pd.Series) -> pd.Series:
    """Format instants for tooltips in the same local time and format as the tables."""
    return pd.to_datetime(values, utc=True).dt.tz_convert(local_timezone()).dt.strftime(TIME_TEXT_FORMAT)


def chart_field(field: str, kind: str, title: str, **options) -> dict:
    return {"field": field, "type": kind, "title": title, **options}


def chart_color(field: str, title: str, colors: dict[str, str]) -> dict:
    return chart_field(field, "nominal", title, scale={"domain": list(colors), "range": list(colors.values())})


def render_chart(title: str, frame: pd.DataFrame, spec: dict, empty_message: str, *, container=st) -> None:
    container.markdown(f"#### {title}")
    if frame.empty:
        container.info(empty_message)
    else:
        container.vega_lite_chart(frame, spec, width="stretch")


def latency_thresholds(axis: str, milliseconds: dict, thresholds: dict[int, str]) -> list[dict]:
    data = {"values": [{"ms": ms, "threshold": name, "label": f"{ms} ms"} for ms, name in thresholds.items()]}
    position = {axis: milliseconds | {"field": "ms"}}
    if axis == "x":
        label_position = {"y": {"value": 2}}
        label_mark = {"align": "right", "baseline": "top", "dx": -4}
    else:
        label_position = {"x": {"value": "width"}}
        label_mark = {"align": "right", "baseline": "bottom", "dx": -4, "dy": -3}
    return [
        {
            "data": data,
            "mark": {"type": "rule", "strokeDash": [4, 4], "strokeWidth": 1, "color": "#64748b"},
            "encoding": {
                **position,
                "tooltip": [
                    chart_field("threshold", "nominal", "Threshold"),
                    chart_field("ms", "quantitative", "Milliseconds"),
                ],
            },
        },
        {
            "data": data,
            "mark": {"type": "text", "fontWeight": "bold", **label_mark},
            "encoding": {**position, **label_position, "text": {"field": "label"}},
        },
    ]


def render_rule_donut(rules: pd.DataFrame) -> None:
    st.markdown("#### Scenario Distribution by Rule")
    evaluated = rules.loc[rules["scenarios_evaluated"] > 0].sort_values("rule_id")
    if evaluated.empty:
        st.info("No evaluated scenarios are available for these rules.")
        return

    slices = []
    rule_colors = {}
    outcome_colors = {}
    for order, row in enumerate(evaluated.itertuples()):
        rule = row.rule_id
        detected, total = row.scenarios_detected, row.scenarios_evaluated
        label = f"{rule} · {detected}/{total}"
        dark, light = RULE_COLORS.get(rule, DEFAULT_RULE_COLORS)
        rule_colors[label] = dark
        outcome_colors[f"{rule} detected"] = dark
        outcome_colors[f"{rule} missed"] = light
        slices.append({
            "rule_id": rule, "rule_order": order, "label": label,
            "evaluated": total, "detected": detected, "missed": total - detected,
        })

    tooltip = [
        chart_field("rule_id", "nominal", "Rule"),
        chart_field("detected", "quantitative", "Detected"),
        chart_field("evaluated", "quantitative", "Evaluated"),
    ]
    radius = "max(0, min(width, height) / 2 - 3)"
    font_size = "max(9, min(16, width / 13))"
    st.vega_lite_chart(
        pd.DataFrame(slices),
        {
            **COMPACT_CHART,
            "config": {
                "view": {"stroke": None},
                "legend": {"orient": "bottom", "offset": 4, "padding": 0, "columnPadding": 8},
            },
            "autosize": {"type": "fit", "contains": "padding", "resize": True},
            # Streamlit's frontend sets padding.bottom itself, so a bare number fails in the browser.
            "padding": dict.fromkeys(("left", "right", "top", "bottom"), 6),
            "resolve": {"scale": {"color": "independent"}},
            # The total sits in the ring as the chart title: Streamlit themes title colours, not text marks,
            # and switching between light and dark does not rerun the app.
            "title": {
                "text": f"{sum(row['evaluated'] for row in slices)} scenarios",
                "orient": "top", "anchor": "middle", "frame": "group", "align": "center", "baseline": "middle",
                # Vega sets a top title's lower edge at -offset; one font size down puts its middle on the centre.
                "offset": {"expr": f"-height / 2 - {font_size}"},
                "fontSize": {"expr": font_size},
            },
            "layer": [
                {
                    "mark": {
                        "type": "arc",
                        "innerRadius": {"expr": f"0.52 * {radius}"},
                        "outerRadius": {"expr": f"0.73 * {radius}"},
                    },
                    "encoding": {
                        "theta": {"field": "evaluated", "type": "quantitative", "stack": "zero"},
                        "order": {"field": "rule_order", "type": "quantitative", "sort": "ascending"},
                        "color": chart_color("label", "Rule · Detected / Evaluated", rule_colors) | {
                            "title": None,
                            "legend": {"columns": {"expr": "max(1, min(5, floor(width / 98)))"}},
                        },
                        "tooltip": tooltip,
                    },
                },
                {
                    "transform": [
                        {"fold": ["detected", "missed"], "as": ["outcome", "count"]},
                        {"filter": "datum.count > 0"},
                        {"calculate": "datum.rule_id + ' ' + datum.outcome", "as": "outcome_key"},
                        {
                            "calculate": "datum.rule_order * 2 + (datum.outcome === 'detected' ? 0 : 1)",
                            "as": "slice_order",
                        },
                    ],
                    "mark": {
                        "type": "arc",
                        "innerRadius": {"expr": f"0.755 * {radius}"},
                        "outerRadius": {"expr": radius},
                    },
                    "encoding": {
                        "theta": {"field": "count", "type": "quantitative", "stack": "zero"},
                        "order": {"field": "slice_order", "type": "quantitative", "sort": "ascending"},
                        "color": chart_color("outcome_key", "Outcome", outcome_colors) | {"legend": None},
                        "tooltip": [*tooltip, chart_field("outcome", "nominal", "Outcome")],
                    },
                },
            ],
        },
        width="stretch",
    )
    st.caption("Outer ring: dark = detected, light = missed.")


def render_overview_charts(rules: pd.DataFrame) -> None:
    donut_column, rates_column = st.columns(2)
    with donut_column:
        render_rule_donut(rules)

    rule = chart_field("rule_id", "nominal", "Rule", axis={"labelAngle": 0})
    rates = rules[["rule_id", *RATE_LABELS]].rename(columns=RATE_LABELS).melt(
        id_vars="rule_id", var_name="metric", value_name="rate",
    ).dropna(subset=["rate"])
    rates["band"] = rates["rate"].map(styles.rate_band)
    rates["rate"] = rates["rate"].astype(float)
    metric = chart_field(
        "metric", "nominal", "Metric", scale={"domain": list(RATE_LABELS.values()), "padding": 0.08},
        axis={"title": None, "orient": "top", "labelAngle": 0, "labelExpr": "split(datum.label, ' ')"},
    )
    rate = chart_field("rate", "quantitative", "Rate", format=".1%")
    render_chart(
        "Recall and Precision by Rule",
        rates,
        {
            **COMPACT_CHART,
            "encoding": {
                "x": metric,
                "y": rule | {"scale": {"padding": 0.1}},
                "tooltip": [rule, metric, rate],
            },
            "layer": [
                {
                    "mark": {"type": "rect", "cornerRadius": 4, "strokeWidth": 1.5},
                    "encoding": {
                        "fill": chart_color("band", "Rate Band", {
                            band: fill for band, (fill, _) in styles.RATE_BADGES.items()
                        }) | {"legend": None},
                        "stroke": chart_color("rule_id", "Rule", RULE_IDENTITY_COLORS) | {"legend": None},
                    },
                },
                {
                    "mark": {"type": "text", "fontWeight": "bold"},
                    "encoding": {
                        "text": rate | {"format": ".0%"},
                        "color": chart_color("band", "Rate Band", {
                            band: ink for band, (_, ink) in styles.RATE_BADGES.items()
                        }) | {"legend": None},
                    },
                },
            ],
        },
        "No recall or precision rates are available for these rules.",
        container=rates_column,
    )

    latency = rules[["rule_id", *LATENCY_COLUMNS]].rename(columns=LATENCY_COLUMNS).melt(
        id_vars="rule_id", var_name="percentile", value_name="ms",
    ).dropna(subset=["ms"])
    latency["ms"] = latency["ms"].astype(float)
    percentile = chart_field("percentile", "nominal", "Percentile", sort=list(LATENCY_COLUMNS.values()))
    upper_limit = max(styles.P50_CRIT_MS, latency["ms"].max()) * 1.1
    milliseconds = chart_field(
        "ms", "quantitative", "Trigger Latency (ms)", scale={"domain": [0, upper_limit], "nice": False},
    )
    render_chart(
        "p50 and p95 Trigger Latency by Rule",
        latency,
        {
            "layer": [
                {
                    "mark": "bar",
                    "encoding": {
                        "x": rule, "xOffset": percentile, "y": milliseconds,
                        "color": chart_color("percentile", "Percentile", PERCENTILE_COLORS),
                        "tooltip": [rule, percentile, milliseconds | {"format": ".1f"}],
                    },
                },
                *latency_thresholds("y", milliseconds, {
                    styles.P50_WARN_MS: "p50 warning",
                    styles.P50_CRIT_MS: "p50 critical / p95 warning",
                }),
            ],
        },
        "No trigger latency is available for these rules.",
    )


def render_overview(rows: list[dict] | None) -> None:
    if rows is None:
        st.error(
            "Detection performance is unavailable. Check the PostgreSQL connection settings, "
            "the APP_ANALYST_DB_PASSWORD environment variable, and access to the dbt mart."
        )
        return
    if not rows:
        st.info("No detection performance data is available yet.")
        return

    overall = next((row for row in rows if row["scope"] == queries.OVERALL_SCOPE), None)
    if overall is not None:
        for column, key in zip(st.columns(3), ("recall", "precision_strict", "precision_related")):
            value = overall[key]
            column.metric(RATE_LABELS[key], f"{value:.2%}" if pd.notna(value) else "N/A")
        if overall["scenarios_evaluated"] == 0 and overall["unique_triggers"] == 0:
            st.info("There are no evaluated scenarios or unique alert triggers yet.")

    st.caption("Recall counts scenarios with an implemented rule whose grace period has elapsed.")
    with st.expander("How Precision Is Measured"):
        st.markdown(
            "- **Alert rows** count every alert, including replay duplicates.\n"
            "- **Unique triggers** count the first alert per transaction and rule. "
            "Strict precision counts injected triggers that fired their expected rule. Related precision also counts alerts "
            "whose window contains injected transactions for the same rule.\n"
            "- **Detections** group alerts by account, rule and matched scenario. "
            "Unmatched alerts form one detection per account and rule. "
            "Detection precision is the share of detections matched to a scenario."
        )

    search = st.text_input("Filter by Scope or Rule", key="overview_filter").strip().casefold()
    visible_rows = [
        {key: value for key, value in row.items() if key != "evaluated_at"}
        for row in rows
        if search in row["scope"].casefold() or search in (row["rule_id"] or "").casefold()
    ]
    if not visible_rows:
        st.info("No rows match the filter.")
        return

    frame = pd.DataFrame(visible_rows)
    table = (
        frame.style.apply(
            lambda row: ["font-weight: bold" if row["scope"] == queries.OVERALL_SCOPE else ""] * len(row),
            axis=1,
        )
        .map(styles.rate_text_style, subset=list(RATE_LABELS))
        .map(styles.p50_text_style, subset=["p50_detection_latency_ms"])
        .map(styles.p95_text_style, subset=["p95_detection_latency_ms"])
        .format(na_rep="")
    )
    st.dataframe(
        table,
        hide_index=True,
        placeholder="—",
        column_config={
            "scope": st.column_config.TextColumn("Scope", pinned=True),
            "rule_id": "Rule",
            "scenarios_evaluated": "Scenarios Evaluated",
            "scenarios_detected": "Scenarios Detected",
            **{
                key: st.column_config.NumberColumn(label, format="percent", step=0.01)
                for key, label in RATE_LABELS.items()
            },
            "unique_triggers": "Unique Triggers",
            "p50_detection_latency_ms": st.column_config.NumberColumn("p50 Trigger Latency (ms)", format="%.0f"),
            "p95_detection_latency_ms": st.column_config.NumberColumn("p95 Trigger Latency (ms)", format="%.0f"),
            "summary_sentence": st.column_config.TextColumn("Summary", width="large"),
        },
    )
    rules = frame.loc[frame["scope"].ne(queries.OVERALL_SCOPE) & frame["rule_id"].notna()]
    render_overview_charts(rules)


def limited_rows(rows: list[dict], limit: int, description: str) -> list[dict]:
    if len(rows) > limit:
        st.warning(f"Showing the first {limit:,} {description}. Narrow the filters to see other matches.")
    return rows[:limit]


def filter_label(value: str | bool | None) -> str:
    if isinstance(value, bool):
        return "Yes" if value else "No"
    return value or "All"


def open_selected_account(key: str, rows: list[dict]) -> None:
    selected = st.session_state[key].selection.rows
    if not selected or selected[0] >= len(rows):
        return

    account_id = rows[selected[0]]["account_id"]
    if account_id:
        st.session_state[TAB_KEY] = "Account"
        st.session_state["current_account"] = account_id
        st.session_state["account_search"] = account_id
        st.session_state["accounts_with_scenarios"] = False
        st.session_state["accounts_with_alerts"] = False
        st.session_state.pop("account_picker", None)


def render_review_table(rows: list[dict], columns: dict, key: str, table: Styler | None = None) -> None:
    st.caption("Select a row to open its account.")
    event = st.dataframe(
        rows if table is None else table,
        column_order=list(columns),
        column_config=columns,
        hide_index=True,
        key=key,
        on_select=partial(open_selected_account, key, rows),
        selection_mode="single-row",
    )
    selected = event.selection.rows
    if selected and selected[0] < len(rows) and not rows[selected[0]]["account_id"]:
        st.info("This scenario has no account linked to a stored transaction yet.")


def render_scenario_charts(frame: pd.DataFrame) -> None:
    status_column, latency_column = st.columns(2)
    scenario_type = chart_field("scenario_type", "nominal", "Scenario Type")
    status = chart_color("status", "Status", STATUS_COLORS)
    scenario_count = chart_field("scenario_count", "quantitative", "Scenarios")
    counts = frame.groupby(["scenario_type", "status"]).size().reset_index(name="scenario_count")
    render_chart(
        "Scenario Status by Type",
        counts,
        {
            **COMPACT_CHART,
            "mark": {"type": "bar", "strokeWidth": 1},
            "encoding": {
                "y": scenario_type | {"axis": {"labelLimit": 140}},
                "x": scenario_count | {"stack": "zero"},
                "color": status,
                "stroke": chart_color("scenario_type", "Scenario Type", SCENARIO_COLORS) | {"legend": None},
                "tooltip": [scenario_type, chart_field("status", "nominal", "Status"), scenario_count],
            },
        },
        "No scenarios match these filters.",
        container=status_column,
    )

    latency = frame[[
        "first_detection_latency_ms", "first_injected_at", "scenario_type", "scenario_id", "account_id", "status",
    ]].dropna(subset=["first_detection_latency_ms"])
    latency["first_detection_latency_ms"] = latency["first_detection_latency_ms"].astype(float)
    milliseconds = chart_field("first_detection_latency_ms", "quantitative", "First Trigger Latency (ms)")
    bin_width = 10
    histogram = (
        latency.assign(bin_start=(latency["first_detection_latency_ms"] // bin_width) * bin_width)
        .groupby("bin_start").size().reset_index(name="scenario_count")
    )
    histogram["bin_end"] = histogram["bin_start"] + bin_width
    bin_axis = milliseconds | {
        "field": "bin_start",
        "scale": {"domain": [0, max(styles.P50_CRIT_MS + bin_width, histogram["bin_end"].max())], "nice": False},
    }
    render_chart(
        "First Trigger Latency Distribution",
        histogram,
        {
            **COMPACT_CHART,
            "layer": [
                {
                    "mark": {"type": "bar", "stroke": "#64748b", "strokeWidth": 0.6},
                    "encoding": {
                        "x": bin_axis | {"bin": "binned"},
                        "x2": {"field": "bin_end"},
                        "y": scenario_count,
                        "color": {
                            "condition": [
                                {"test": f"datum.bin_start >= {styles.P50_CRIT_MS}", "value": styles.RED_FILL},
                                {"test": f"datum.bin_start >= {styles.P50_WARN_MS}", "value": styles.ORANGE_FILL},
                            ],
                            "value": styles.GREEN_FILL,
                        },
                        "tooltip": [
                            chart_field("bin_start", "quantitative", "From (ms)"),
                            chart_field("bin_end", "quantitative", "Up to (ms), Exclusive"),
                            scenario_count,
                        ],
                    },
                },
                *latency_thresholds("x", bin_axis, P50_THRESHOLDS),
            ],
        },
        "No first trigger latency is available for these scenarios.",
        container=latency_column,
    )

    injection_time = chart_field(
        "first_injected_at", "temporal", "First Injection (Simulated)",
        axis={"tickCount": 7, "format": "%H:%M"},
    )
    detections = latency.loc[latency["status"].ne("Missed")].dropna(subset=["first_injected_at"])
    render_chart(
        "First Trigger Latency by Injection Time",
        detections.assign(first_injected_text=local_text_column(detections["first_injected_at"])),
        {
            "mark": {"type": "point", "filled": True},
            "encoding": {
                "x": injection_time, "y": milliseconds,
                "color": chart_color("scenario_type", "Scenario Type", SCENARIO_COLORS),
                "tooltip": [
                    chart_field("scenario_id", "nominal", "Scenario ID"),
                    chart_field("account_id", "nominal", "Account ID"),
                    chart_field("status", "nominal", "Status"),
                    chart_field("first_injected_text", "nominal", "First Injection (Simulated)"),
                    milliseconds | {"format": ".2f"},
                ],
            },
        },
        "No detections with a simulated injection time match these filters.",
    )


def render_scenarios() -> None:
    types = limited_rows(load_scenario_types(), queries.FILTER_OPTION_LIMIT, "scenario types")
    if not types:
        st.info("No injected scenarios are available yet.")
        return

    type_column, evaluable_column, status_column = st.columns(3)
    scenario_type = type_column.selectbox(
        "Scenario Type", [None, *(row["scenario_type"] for row in types)],
        format_func=filter_label, key="scenario_type",
    )
    evaluable = evaluable_column.selectbox(
        "Evaluable", [None, True, False], format_func=filter_label, key="scenario_evaluable",
    )
    status = status_column.selectbox(
        "Status", [None, *queries.SCENARIO_STATUSES], format_func=filter_label, key="scenario_status",
    )
    st.caption("Missed scenarios appear first. A scenario is missed when it is evaluable and has no strict detection.")
    rows = limited_rows(load_scenarios(scenario_type, evaluable, status), queries.ROW_LIMIT, "scenarios")
    if rows:
        frame = pd.DataFrame(rows)
        table = (
            frame.style.map(styles.status_cell_style, subset=["status"])
            .map(styles.p50_text_style, subset=["first_detection_latency_ms"])
            .format(na_rep="")
        )
        render_review_table(rows, scenario_columns(), "scenarios_review", table)
        render_scenario_charts(frame)
    else:
        st.info("No scenarios match these filters.")


def render_alerts() -> None:
    rules = limited_rows(load_alert_rules(), queries.FILTER_OPTION_LIMIT, "rules")
    if not rules:
        st.info("No evaluated alerts are available yet.")
        return

    rule_column, label_column, trigger_column = st.columns(3, vertical_alignment="bottom")
    rule = rule_column.selectbox(
        "Rule", [None, *(row["rule_id"] for row in rules)], format_func=filter_label, key="alert_rule",
    )
    labels = tuple(label_column.multiselect("Evaluation Labels", queries.ALERT_LABELS, key="alert_labels"))
    first_only = trigger_column.checkbox("First Triggers Only", key="alert_first_only")

    counts = load_alert_counts(rule, labels, first_only)
    if not counts:
        st.info("No alerts match these filters.")
        return

    render_alert_charts(rule, labels, first_only, counts)

    st.subheader("Alerts to Review" if not labels else "Matching Alerts")
    if not labels:
        st.caption("The review list shows false_positive and scenario_related alerts by default.")
    rows = limited_rows(
        load_alerts(rule, labels or queries.REVIEW_ALERT_LABELS, first_only), queries.ROW_LIMIT, "alerts",
    )
    if rows:
        render_review_table(rows, alert_columns(), "alerts_review")
    else:
        st.info("No alerts in the review list match these filters.")


def render_alert_charts(rule: str | None, labels: tuple[str, ...], first_only: bool, counts: list[dict]) -> None:
    label_column, severity_column = st.columns(2)
    event_day = chart_field("event_day", "ordinal", "Event Day (Simulated, Local Time)")
    label = chart_field("evaluation_label", "nominal", "Evaluation Label")
    label_color = chart_color("evaluation_label", "Evaluation Label", ALERT_LABEL_COLORS)
    rule_field = chart_field("rule_id", "nominal", "Rule", axis={"labelAngle": 0})
    rule_stroke = chart_color("rule_id", "Rule", RULE_IDENTITY_COLORS) | {"legend": None}
    alert_count = chart_field("alert_count", "quantitative", "Alerts")
    render_chart(
        "Alert Labels by Rule",
        pd.DataFrame(counts),
        {
            **COMPACT_CHART,
            "mark": {"type": "bar", "strokeWidth": 1},
            "encoding": {
                "x": rule_field, "y": alert_count | {"stack": "zero"}, "color": label_color,
                "stroke": rule_stroke,
                "tooltip": [rule_field, label, alert_count],
            },
        },
        "No alerts match these filters.",
        container=label_column,
    )
    chart_specs = (
        (
            severity_column,
            "Alert Severity by Rule",
            load_alert_severity_counts,
            {
                **COMPACT_CHART,
                "mark": {"type": "bar", "strokeWidth": 1},
                "encoding": {
                    "x": rule_field,
                    "y": alert_count | {"stack": "zero"},
                    "color": chart_color("severity", "Severity", SEVERITY_COLORS),
                    "stroke": rule_stroke,
                    "tooltip": [rule_field, chart_field("severity", "nominal", "Severity"), alert_count],
                },
            },
        ),
        (
            st,
            "Alerts by Event Day",
            partial(load_daily_alert_counts, timezone=local_timezone()),
            {
                "mark": "bar",
                "encoding": {
                    "x": event_day | {"sort": "ascending", "axis": {"labelAngle": 0, "labelOverlap": "greedy"}},
                    "y": alert_count | {"stack": "zero"},
                    "color": label_color,
                    "tooltip": [event_day, label, alert_count],
                },
            },
        ),
    )
    for container, title, load, spec in chart_specs:
        try:
            frame = pd.DataFrame(load(rule, labels, first_only))
        except DATA_ERRORS:
            container.markdown(f"#### {title}")
            container.info("Alert chart data is unavailable.")
            continue
        if "event_day" in frame:
            frame["event_day"] = frame["event_day"].astype(str)
        render_chart(title, frame, spec, "No alerts match these filters.", container=container)


def render_timeline(account_id: str) -> None:
    st.subheader("Transaction Timeline")
    injected_only = st.checkbox("Injected Transactions Only", key="injected_only")
    rows = limited_rows(load_timeline(account_id, injected_only), queries.ROW_LIMIT, "transactions")
    if not rows:
        kind = "injected transactions" if injected_only else "transactions"
        st.info(f"No {kind} are available for this account.")
        return

    frame = pd.DataFrame(rows)
    frame["scenario_id"] = frame["scenario_id"].map(lambda value: queries.text_or_empty(value)[:8] or None)
    frame = frame.astype(dict.fromkeys(TIMELINE_CHECKBOX_COLUMNS, "boolean"))
    frame["rule"] = [
        queries.timeline_rule_label(ids, names)
        for ids, names in zip(frame.pop("alert_rule_ids"), frame.pop("alert_rule_names"))
    ]
    columns = {
        "account_txn_seq": "Seq",
        "event_time": local_datetime_column(SIMULATED_TIME_TITLE),
        "txn_type": "Transaction Type",
        "channel": "Channel",
        "amount": st.column_config.NumberColumn("Amount", format="localized", step=0.01),
        "currency": "Currency",
        "city": "City",
        "country": "Country",
        "device_id": "Device",
        "previous_device_id": "Previous Device",
        "days_since_previous_txn": "Days Since Previous Txn",
        "device_changed": "Device Changed",
        "is_new_device": "New Device",
        "city_changed": "City Changed",
        "country_changed": "Country Changed",
        "is_new_country": "New Country",
        "rule": "Rule",
        "alert_max_severity": "Severity",
        "first_alert_time": local_datetime_column("First Alert Time (Real Clock)"),
        "injected_scenario": "Injected Scenario",
        "scenario_id": "Scenario ID",
        "injected_at": local_datetime_column("Injected at (Simulated)"),
        "evaluation_labels": "Alert Labels",
        "transaction_id": "Transaction ID",
    }
    st.dataframe(
        frame.style.apply(styles.highlight_injected, axis=None).format(na_rep=""),
        column_order=list(columns),
        column_config=columns,
        hide_index=True,
        placeholder="—",
    )
    render_timeline_charts(frame)


def render_timeline_charts(frame: pd.DataFrame) -> None:
    transactions = frame[["account_txn_seq", "event_time", "txn_type", "channel", "amount", "evaluation_labels"]].assign(
        injection=frame["scenario_id"].notna().map({True: "Injected", False: "Normal"}),
        alert=frame["rule"].notna().map({True: "Alert", False: "No alert"}),
        event_time_text=local_text_column(frame["event_time"]),
    )
    transactions["amount"] = transactions["amount"].astype(float)
    seq = chart_field("account_txn_seq", "ordinal", "Transaction Sequence", sort="ascending")
    event_time = chart_field("event_time", "temporal", SIMULATED_TIME_TITLE)
    event_time_text = chart_field("event_time_text", "nominal", SIMULATED_TIME_TITLE)
    txn_type = chart_field("txn_type", "nominal", "Transaction Type")
    channel = chart_field("channel", "nominal", "Channel")
    amount = chart_field("amount", "quantitative", "Amount")
    injection = chart_field("injection", "nominal", "Transaction")

    render_chart(
        "Amount by Transaction Sequence",
        transactions.dropna(subset=["account_txn_seq", "amount"]),
        {
            "mark": "bar",
            "encoding": {
                "x": seq, "y": amount, "color": chart_color("injection", "Transaction", INJECTION_COLORS),
                "tooltip": [seq, event_time_text, txn_type, channel, amount | {"format": ",.2f"}, injection],
            },
        },
        "No transaction amounts are available.",
    )

    alert_colors = {"Alert": "#b91c1c", "No alert": "#64748b"}
    alert = chart_field("alert", "nominal", "Alert Status")
    render_chart(
        "Transaction Amounts Over Time",
        transactions.dropna(subset=["event_time", "amount"]),
        {
            **COMPACT_CHART,
            "mark": {"type": "point", "filled": True, "size": 72},
            "encoding": {
                "x": event_time, "y": amount,
                "color": chart_color("alert", "Alert Status", alert_colors),
                "shape": alert | {"scale": {"domain": list(alert_colors), "range": ["diamond", "circle"]}},
                "tooltip": [
                    event_time_text, amount | {"format": ",.2f"}, txn_type, channel, alert,
                    chart_field("evaluation_labels", "nominal", "Evaluation Labels"),
                ],
            },
        },
        "No transaction amounts with a simulated event time are available.",
    )

    counts = (
        transactions.groupby(["txn_type", "channel", "injection"]).size()
        .unstack("injection", fill_value=0).reindex(columns=list(INJECTION_COLORS), fill_value=0)
        .stack().reset_index(name="transaction_count")
    )
    st.markdown("#### Transaction Type and Channel Distribution")
    if counts.empty:
        st.info("No transaction types and channels are available.")
        return
    # Streamlit cannot stretch a faceted chart, so each group gets its own full-width column and shared scales.
    type_totals = counts.groupby(["injection", "txn_type"])["transaction_count"].sum()
    transaction_count = chart_field("transaction_count", "quantitative", "Transactions")
    count_axis = transaction_count | {
        "stack": "zero",
        "scale": {"domain": [0, max(1, int(type_totals.max()))]},
        "axis": {"format": "d", "tickMinStep": 1},
    }
    type_axis = txn_type | {
        "scale": {"domain": sorted(counts["txn_type"].unique())},
        "axis": {"title": None, "labelExpr": "join(split(datum.label, '_'), ' ')"},
    }
    for column, group in zip(st.columns(2), INJECTION_COLORS):
        column.vega_lite_chart(
            counts.loc[counts["injection"].eq(group)],
            {
                # Total height under Streamlit's fit autosize; a right legend leaves the bars most of it.
                "height": 360,
                "title": {"text": group, "anchor": "start", "fontWeight": "bold"},
                "config": {"legend": {"orient": "right"}},
                "mark": "bar",
                "encoding": {
                    "y": type_axis,
                    "x": count_axis,
                    "color": chart_color("channel", "Channel", CHANNEL_COLORS),
                    "tooltip": [txn_type, channel, injection, transaction_count],
                },
            },
            width="stretch",
        )


def render_account() -> str | None:
    """Render the account view and return the selected account ID for the URL."""
    search_column, scenario_column, alert_column = st.columns(3)
    search = search_column.text_input("Search by Account Label or ID", key="account_search")
    scenarios_only = scenario_column.checkbox("Accounts With Scenarios Only", key="accounts_with_scenarios")
    alerts_only = alert_column.checkbox("Accounts With Alerts Only", key="accounts_with_alerts")
    accounts = limited_rows(load_accounts(search, scenarios_only, alerts_only), queries.ACCOUNT_LIMIT, "accounts")
    if not accounts:
        if search.strip() or scenarios_only or alerts_only:
            st.info("No accounts match these filters.")
        else:
            st.info("No accounts are available yet.")
        return None

    labels = {row["account_id"]: row["label"] for row in accounts}
    account_ids = list(labels)
    current = st.session_state.get("current_account")
    account_id = st.selectbox(
        "Account", account_ids, index=account_ids.index(current) if current in labels else None,
        format_func=labels.__getitem__, key="account_picker", placeholder="Choose an account",
    )
    if account_id is None:
        st.info("Choose an account to see its scenarios, alerts, and transactions.")
        return None
    st.session_state["current_account"] = account_id

    st.subheader("Injected Scenarios")
    status_column, _ = st.columns(2)
    status = status_column.selectbox(
        "Scenario Status", [None, *queries.SCENARIO_STATUSES], format_func=filter_label, key="account_scenario_status",
    )
    scenarios = limited_rows(load_scenarios(status=status, account_id=account_id), queries.ROW_LIMIT, "scenarios")
    if scenarios:
        table = (
            pd.DataFrame(scenarios).style.map(styles.status_cell_style, subset=["status"])
            .map(styles.latency_style, subset=["first_detection_latency_ms"])
            .format(na_rep="")
        )
        columns = scenario_columns()
        st.dataframe(table, column_order=list(columns), column_config=columns, hide_index=True)
    else:
        st.info("No injected scenarios match for this account.")

    st.subheader("Account Alerts")
    label = st.selectbox(
        "Alert Label", [None, *queries.ALERT_LABELS], format_func=filter_label, key="account_alert_label",
    )
    alerts = limited_rows(
        load_alerts(labels=(label,) if label else (), account_id=account_id), queries.ROW_LIMIT, "alerts",
    )
    if alerts:
        columns = alert_columns()
        st.dataframe(
            pd.DataFrame(alerts).style.apply(styles.highlight_alerts, axis=None).format(na_rep=""),
            column_order=list(columns), column_config=columns, hide_index=True,
        )
    else:
        st.info("No alerts match for this account.")

    render_timeline(account_id)
    return account_id


def apply_url_state() -> None:
    """Open the tab and account named in the URL once per session; unknown values are ignored."""
    if st.session_state.get(URL_LOADED_KEY):
        return
    st.session_state[URL_LOADED_KEY] = True
    tab, account_id = navigation.parse_url_state(st.query_params.to_dict())
    if tab:
        st.session_state[TAB_KEY] = tab
    if account_id:
        st.session_state["current_account"] = account_id
        st.session_state["account_search"] = account_id


def sync_url(tab: str | None, account_id: str | None) -> None:
    target = navigation.url_params(tab, account_id)
    # Writing query parameters does not rerun the app, so this cannot loop.
    if st.query_params.to_dict() != target:
        st.query_params.from_dict(target)


def main() -> None:
    st.set_page_config(page_title="AML Detection Control Dashboard", layout="wide")
    st.title("AML Detection Control Dashboard")
    if st.button("Refresh"):
        st.cache_data.clear()
    try:
        overview_rows = load_overview()
    except DATA_ERRORS:
        overview_rows = None
    if overview_rows:
        evaluated_at = overview_rows[0]["evaluated_at"]
        st.caption(f"Evaluated at (real clock) · {local_text(evaluated_at)}")

    apply_url_state()
    # Keep filters when their tab's widgets are absent during a rerun.
    for key in FILTER_KEYS:
        if key in st.session_state:
            st.session_state[key] = st.session_state[key]

    tabs = st.tabs(list(navigation.TABS), key=TAB_KEY, on_change="rerun")
    renderers = (partial(render_overview, overview_rows), render_scenarios, render_alerts, render_account)
    for label, tab, render in zip(navigation.TABS, tabs, renderers):
        if tab.open:
            with tab:
                try:
                    selected = render()
                except DATA_ERRORS:
                    st.error(
                        "Analyst data is unavailable. Check the PostgreSQL connection settings, "
                        "APP_ANALYST_DB_PASSWORD, and access to the dbt models."
                    )
                else:
                    # Leave the URL as it is when data fails to load, so a refresh can retry the same view.
                    sync_url(label, selected if label == navigation.ACCOUNT_TAB else None)


if __name__ == "__main__":
    main()
