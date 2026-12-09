"""Learn account activity and track takeover sessions in stream event time."""

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal


@dataclass
class TakeoverSession:
    device_id: str
    country: str
    start_time: datetime
    baseline_mean: Decimal
    known_device_count: int
    known_countries: list[str]
    transactions: list


@dataclass
class AccountActivity:
    learning_amounts: list[Decimal] = field(default_factory=list)
    learning_ids: set[str] = field(default_factory=set)
    devices: set[str] = field(default_factory=set)
    countries: set[str] = field(default_factory=set)
    session: TakeoverSession | None = None


class AccountBaseline:
    def __init__(self, config: dict):
        self.learning_txn_count = config["learning_txn_count"]
        self.window = timedelta(hours=config["window_hours"])
        self._accounts: dict[str, AccountActivity] = {}

    def record(self, transaction) -> None:
        account = self._accounts.get(transaction.account_id)
        if account is None:
            account = self._accounts[transaction.account_id] = AccountActivity()
        if transaction.transaction_id in account.learning_ids:
            return

        device_id = transaction.device_id or None
        country = transaction.country
        if len(account.learning_ids) < self.learning_txn_count:
            account.learning_amounts.append(transaction.amount)
            account.learning_ids.add(transaction.transaction_id)
        else:
            new_device = device_id is not None and device_id not in account.devices
            new_country = country not in account.countries
            session = account.session
            if session is not None:
                elapsed = transaction.event_time - session.start_time
                if elapsed > self.window:
                    account.session = None
                elif elapsed >= timedelta(0) and not any(
                    item.transaction_id == transaction.transaction_id
                    for item in session.transactions
                ):
                    session.transactions.append(transaction)

            if new_device and new_country and (
                account.session is None or account.session.device_id != device_id
            ):
                account.session = TakeoverSession(
                    device_id=device_id,
                    country=country,
                    start_time=transaction.event_time,
                    baseline_mean=sum(account.learning_amounts) / len(account.learning_amounts),
                    known_device_count=len(account.devices),
                    known_countries=sorted(account.countries),
                    transactions=[transaction],
                )

        if device_id is not None:
            account.devices.add(device_id)
        account.countries.add(country)

    def session(self, account_id) -> TakeoverSession | None:
        account = self._accounts.get(account_id)
        return account.session if account is not None else None
