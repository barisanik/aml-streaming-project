"""Track account inactivity and reactivation in stream event time."""

from dataclasses import dataclass
from datetime import datetime, timedelta


@dataclass
class Reactivation:
    previous_activity_time: datetime
    start_time: datetime
    gap: timedelta
    transactions: list


@dataclass
class AccountActivity:
    last_event_time: datetime
    reactivation: Reactivation | None = None


class AccountHistory:
    def __init__(self, config: dict):
        self.min_gap = timedelta(days=config["min_dormant_days"])
        self.window = timedelta(hours=config["window_hours"])
        self._accounts: dict[str, AccountActivity] = {}

    def record(self, transaction) -> None:
        account = self._accounts.get(transaction.account_id)
        event_time = transaction.event_time
        if account is None:
            self._accounts[transaction.account_id] = AccountActivity(event_time)
            return

        gap = event_time - account.last_event_time
        if gap >= self.min_gap:
            account.reactivation = Reactivation(
                previous_activity_time=account.last_event_time,
                start_time=event_time,
                gap=gap,
                transactions=[transaction],
            )
        elif (reactivation := account.reactivation) is not None:
            elapsed = event_time - reactivation.start_time
            if elapsed > self.window:
                account.reactivation = None
            # Activity from before the start, including a replayed backfill, cannot count.
            elif elapsed >= timedelta(0) and not any(
                item.transaction_id == transaction.transaction_id
                for item in reactivation.transactions
            ):
                reactivation.transactions.append(transaction)

        account.last_event_time = max(account.last_event_time, event_time)

    def reactivation(self, account_id) -> Reactivation | None:
        account = self._accounts.get(account_id)
        return account.reactivation if account is not None else None
