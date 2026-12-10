"""Pure cell-style pickers for the analyst UI tables (no Streamlit dependency)."""

import pandas as pd

if __package__:
    from .queries import text_or_empty
else:
    from queries import text_or_empty

# Pastel styles in the same Tailwind 100/200 family as the injected-transaction highlight.
AMBER_FILL = "#fef3c7"
RATE_AMBER_FILL = "#fde68a"
GREEN_FILL = "#bbf7d0"
DARK_GREEN_FILL = "#4ade80"
ORANGE_FILL = "#fed7aa"
RED_FILL = "#fecaca"
GRAY_FILL = "#e2e8f0"
AMBER_INK = "#422006"
GREEN_INK = "#052e16"
ORANGE_INK = "#431407"
RED_INK = "#450a0a"
INJECTED_STYLE = f"background-color: {AMBER_FILL}; color: {AMBER_INK}"
GREEN_CELL_STYLE = f"background-color: {GREEN_FILL}; color: {GREEN_INK}"
ORANGE_CELL_STYLE = f"background-color: {ORANGE_FILL}; color: {ORANGE_INK}"
RED_CELL_STYLE = f"background-color: {RED_FILL}; color: {RED_INK}"
RATE_BADGES = {
    "low": (RED_FILL, RED_INK),
    "fair": (RATE_AMBER_FILL, AMBER_INK),
    "good": (GREEN_FILL, GREEN_INK),
    "high": (DARK_GREEN_FILL, GREEN_INK),
}
LABEL_CELL_STYLES = {"true_positive": GREEN_CELL_STYLE, "false_positive": RED_CELL_STYLE}
STATUS_CELL_STYLES = {"Detected": GREEN_CELL_STYLE, "Missed": RED_CELL_STYLE}
SEVERITY_STYLES = {"low": GREEN_CELL_STYLE, "medium": ORANGE_CELL_STYLE, "high": RED_CELL_STYLE}
# detection_latency_ms is wall-clock milliseconds from produced_at to alert_time.
LATENCY_WARN_MS = 50
LATENCY_CRIT_MS = 100
P50_WARN_MS = 50
P50_CRIT_MS = 100
P95_WARN_MS = 100
P95_CRIT_MS = 200
RATE_LOW_PERCENT = 50
RATE_GOOD_PERCENT = 75
RATE_HIGH_PERCENT = 85


def label_cell_style(label: object) -> str:
    """Green for true positives, red for false positives; other labels stay neutral."""
    return LABEL_CELL_STYLES.get(text_or_empty(label), "")


def status_cell_style(status: object) -> str:
    return STATUS_CELL_STYLES.get(text_or_empty(status), "")


def severity_style(severity: object) -> str:
    return SEVERITY_STYLES.get(text_or_empty(severity).casefold(), "")


def latency_style(latency_ms: object) -> str:
    if latency_ms is None or isinstance(latency_ms, bool) or pd.isna(latency_ms):
        return ""
    if latency_ms >= LATENCY_CRIT_MS:
        return RED_CELL_STYLE
    if latency_ms >= LATENCY_WARN_MS:
        return ORANGE_CELL_STYLE
    return ""


def rate_band(value: object) -> str:
    if value is None or isinstance(value, bool) or pd.isna(value):
        return ""
    percent = value * 100
    if percent <= RATE_LOW_PERCENT:
        return "low"
    if percent < RATE_GOOD_PERCENT:
        return "fair"
    if percent < RATE_HIGH_PERCENT:
        return "good"
    return "high"


def rate_text_style(value: object) -> str:
    band = rate_band(value)
    if not band:
        return ""
    fill, ink = RATE_BADGES[band]
    return f"background-color: {fill}; color: {ink}"


def _latency_text_style(ms: object, warn_ms: int, crit_ms: int) -> str:
    if ms is None or isinstance(ms, bool) or pd.isna(ms):
        return ""
    if ms >= crit_ms:
        return RED_CELL_STYLE
    if ms >= warn_ms:
        return ORANGE_CELL_STYLE
    return GREEN_CELL_STYLE


def p50_text_style(ms: object) -> str:
    return _latency_text_style(ms, P50_WARN_MS, P50_CRIT_MS)


def p95_text_style(ms: object) -> str:
    return _latency_text_style(ms, P95_WARN_MS, P95_CRIT_MS)


def highlight_injected(frame: pd.DataFrame) -> pd.DataFrame:
    styles = pd.DataFrame("", index=frame.index, columns=frame.columns)
    # Streamlit draws checkboxes with theme colors that Styler cannot override.
    text_columns = frame.select_dtypes(exclude="bool").columns
    styles.loc[frame["scenario_id"].notna(), text_columns] = INJECTED_STYLE
    return styles


def highlight_alerts(frame: pd.DataFrame) -> pd.DataFrame:
    """Colour evaluation label, severity and latency cells."""
    styles = pd.DataFrame("", index=frame.index, columns=frame.columns)
    for column, style in (
        ("evaluation_label", label_cell_style),
        ("severity", severity_style),
        ("detection_latency_ms", latency_style),
    ):
        if column in frame:
            styles[column] = frame[column].map(style)
    return styles
