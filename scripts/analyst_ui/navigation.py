"""URL query-parameter state for the analyst UI (no Streamlit dependency)."""

import uuid
from collections.abc import Mapping

TABS = ("Overview", "Scenarios", "Alerts", "Account")
ACCOUNT_TAB = "Account"
TAB_PARAM = "tab"
ACCOUNT_PARAM = "account"


def _last_value(value: object) -> str:
    if isinstance(value, (list, tuple)):
        value = value[-1] if value else ""
    return value.strip() if isinstance(value, str) else ""


def parse_tab(value: object) -> str | None:
    """Return the tab label matching value (case-insensitive), or None when it is unknown."""
    wanted = _last_value(value).casefold()
    return next((tab for tab in TABS if tab.casefold() == wanted), None)


def parse_account_id(value: object) -> str | None:
    """Return the canonical UUID text, or None when value is not a UUID."""
    try:
        return str(uuid.UUID(_last_value(value)))
    except ValueError:
        return None


def parse_url_state(params: Mapping[str, object]) -> tuple[str | None, str | None]:
    return parse_tab(params.get(TAB_PARAM)), parse_account_id(params.get(ACCOUNT_PARAM))


def url_params(tab: str | None, account_id: str | None) -> dict[str, str]:
    """Query parameters for the current view; the account is kept only on the Account tab."""
    params = {TAB_PARAM: tab} if tab in TABS else {}
    if tab == ACCOUNT_TAB and account_id:
        params[ACCOUNT_PARAM] = account_id
    return params
