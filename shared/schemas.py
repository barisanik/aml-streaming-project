"""    
# ============================================================================ #
    Script: Schemas
# ============================================================================ #
    Purpose: Includes shared pydantic schemas and category enums for the AML/Fraud platform to keep single source of truth and avoid conflicts.    
    Rules: 
    - All enum values are lowercase.
# ============================================================================ #
"""

from datetime import datetime
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from enum import Enum
from typing import Optional
from uuid import UUID, uuid5
from pydantic import BaseModel, Field, field_validator


#-- Category: Money helpers

CENT = Decimal("0.01")


def to_cents(amount, rounding=ROUND_HALF_UP) -> Decimal:
    """Return amount as a Decimal at cent precision.

    The default rounding is half away from zero, the way PostgreSQL rounds into numeric(18, 2),
    so a value kept in memory equals the value stored in raw.transactions.
    Floats go through their shortest repr, so 0.1 becomes Decimal("0.1") and not its binary expansion.
    """
    if not isinstance(amount, Decimal):
        amount = Decimal(repr(float(amount))) if isinstance(amount, float) else Decimal(str(amount))
    return amount.quantize(CENT, rounding=rounding)


#-- Category: Enums

# Transaction Type
class TxnType(str, Enum):
    TRANSFER_IN = "transfer_in"
    TRANSFER_OUT = "transfer_out"
    CARD_PAYMENT = "card_payment"
    CASH_DEPOSIT = "cash_deposit"
    CASH_WITHDRAWAL = "cash_withdrawal"

# Transaction Channel
class Channel(str, Enum):
    MOBILE = "mobile"
    WEB = "web"
    ATM = "atm"
    BRANCH = "branch"

# Fraud Scenario
class ScenarioType(str, Enum):
    STRUCTURING = "structuring"
    SMURFING = "smurfing"
    MULE_FAN_IN = "mule_fan_in"
    ACCOUNT_TAKEOVER = "account_takeover"
    DORMANT_ACTIVATION = "dormant_activation"

# Severity
class Severity(str, Enum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"

# Income Segment of Customer
class IncomeSegment(str, Enum):
    """Income bracket used to parametrize a profile's typical transaction size."""
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"

# Customer Entity Type
class EntitySegment(str, Enum):
    """Customer entity type. Thresholds are looked up per segment."""
    INDIVIDUAL = "individual"


#-- Category: Core message schemas

class Transaction(BaseModel):
    """A single bank transaction event, produced to the transactions topic."""

    transaction_id: str
    account_id: str
    counterparty_id: str
    amount: Decimal
    currency: str
    txn_type: TxnType
    merchant_category: Optional[str] = None
    channel: Channel
    city: str
    country: str
    event_time: datetime  # simulated clock (UTC), used for rule windows
    produced_at: datetime  # real wall-clock (UTC), used for latency measurement
    device_id: Optional[str] = None

    @field_validator("amount")
    @classmethod
    def amount_in_cents(cls, amount: Decimal) -> Decimal:
        """Keep every parsed amount at cent precision, as raw.transactions stores it."""
        try:
            return to_cents(amount)
        except InvalidOperation as e:
            raise ValueError("amount cannot be represented at cent precision") from e


class Alert(BaseModel):
    """A rule-engine alert, written to Postgres and to the alerts topic."""

    alert_id: str
    transaction_id: str
    account_id: str
    rule_id: str
    rule_name: str
    severity: Severity
    window_summary: dict = Field(
        description="Explainability payload: window counters/totals that triggered the rule."
    )
    event_time: datetime
    alert_time: datetime  # wall-clock
    detection_latency_ms: int  # alert_time - produced_at, in milliseconds


class AnswerKey(BaseModel):
    """Ground-truth label for an injected fraud/AML scenario transaction. Written directly to Postgres by the producer; never sent through the transactions topic."""

    transaction_id: str
    scenario_id: str
    scenario_type: ScenarioType
    injected_at: datetime


class ConsumerHeartbeat(BaseModel):
    """Periodic consumer progress record, feeding the Grafana lag panel."""

    consumer_group: str
    topic: str
    partition: int
    committed_offset: int
    messages_processed: int
    heartbeat_at: datetime  # wall-clock


def profile_device_id(account_id: str, channel: str) -> str:
    """Derive a profile's default device without consuming simulator randomness."""
    return "DEV-" + uuid5(UUID(account_id), channel).hex[:16]


class Profile(BaseModel):
    """A synthetic customer profile, generated once by profile_gen.py.

    Used by the producer to shape realistic transaction generation.
    """

    account_id: str
    home_city: str
    home_country: str
    income_segment: IncomeSegment
    avg_amount_mu: float  # lognormal location parameter for this account's transaction amounts
    avg_amount_sigma: float  # lognormal scale parameter
    active_hour_start: int  # 0-23, inclusive
    active_hour_end: int  # 0-23, inclusive
    weekly_txn_frequency: float
    preferred_merchant_categories: list[str]
    last_activity_at: datetime  # used to seed dormant-account scenarios
    mobile_device_id: str
    web_device_id: str
    segment: EntitySegment = EntitySegment.INDIVIDUAL