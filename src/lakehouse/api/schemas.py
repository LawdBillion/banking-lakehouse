"""Response models for the provisioning API (validated, typed, documented in /docs).

Money is serialised as a decimal STRING ("1250.50") so no client ever round-trips it through a float.
Timestamps are always timezone-aware UTC.
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Annotated, Generic, TypeVar

from pydantic import AfterValidator, BaseModel, ConfigDict, Field


def _utc(v: datetime | None) -> datetime | None:
    if v is None:
        return None
    return v.replace(tzinfo=UTC) if v.tzinfo is None else v.astimezone(UTC)


UtcDatetime = Annotated[datetime, AfterValidator(_utc)]
Money = Decimal


class Out(BaseModel):
    model_config = ConfigDict(from_attributes=True)


class CustomerOut(Out):
    customer_id: str
    first_name: str | None = None
    last_name: str | None = None
    full_name: str | None = None
    email: str | None = Field(None, description="Masked unless the caller holds the pii:read permission")
    phone: str | None = Field(None, description="Masked unless the caller holds the pii:read permission")
    date_of_birth: str | None = Field(None, description="ISO date, or YYYY-**-** when masked")
    province: str | None = None
    segment: str | None = None
    kyc_status: str | None = None
    created_at: UtcDatetime | None = None
    updated_at: UtcDatetime | None = None


class AccountOut(Out):
    account_id: str
    customer_id: str
    account_type: str | None = None
    currency: str | None = None
    balance: Money | None = None
    status: str | None = None
    opened_at: UtcDatetime | None = None
    updated_at: UtcDatetime | None = None


class TransactionOut(Out):
    transaction_id: str
    account_id: str
    txn_ts: UtcDatetime
    txn_date: date
    amount: Money
    txn_type: str
    signed_amount: Money
    currency: str | None = None
    channel: str | None = None
    merchant: str | None = None
    status: str | None = None
    updated_at: UtcDatetime | None = None


class PaymentOut(Out):
    payment_id: str
    account_id: str
    beneficiary_name: str | None = None
    beneficiary_account: str | None = Field(None, description="Masked (last 4 digits) unless pii:read")
    amount: Money
    currency: str | None = None
    payment_method: str | None = None
    status: str | None = None
    payment_date: date | None = None
    updated_at: UtcDatetime | None = None


class LoanOut(Out):
    loan_id: str
    customer_id: str
    account_id: str | None = None
    loan_type: str | None = None
    principal: Money
    outstanding_balance: Money
    interest_rate_pct: float | None = None
    term_months: int | None = None
    status: str | None = None
    originated_on: date | None = None
    updated_at: UtcDatetime | None = None


class Customer360Out(Out):
    customer_id: str
    full_name: str | None = None
    province: str | None = None
    segment: str | None = None
    kyc_status: str | None = None
    accounts_total: int
    accounts_open: int
    total_balance_zar: Money
    loans_active: int
    loans_outstanding_zar: Money
    lifetime_txn_count: int
    lifetime_debits: Money
    lifetime_credits: Money
    last_txn_at: UtcDatetime | None = None


class AccountSummaryOut(Out):
    account_id: str
    customer_id: str
    account_type: str | None = None
    status: str | None = None
    balance: Money | None = None
    txn_count: int
    total_debits: Money
    total_credits: Money
    last_txn_at: UtcDatetime | None = None


class DailyTransactionsOut(Out):
    txn_date: date
    channel: str
    posted_count: int
    pending_count: int
    debit_total: Money
    credit_total: Money


class PipelineRunOut(Out):
    run_id: str
    started_at: UtcDatetime | None = None
    finished_at: UtcDatetime | None = None
    status: str
    mode: str | None = None


class AuditEntryOut(Out):
    id: int
    ts: UtcDatetime
    username: str | None = None
    role: str | None = None
    method: str | None = None
    path: str | None = None
    status_code: int | None = None
    pii_unmasked: bool | None = None
    rows_returned: int | None = None


class TokenOut(BaseModel):
    access_token: str
    token_type: str = "bearer"
    expires_in: int
    role: str


class UserOut(BaseModel):
    username: str
    role: str
    permissions: list[str]


T = TypeVar("T")


class Pagination(BaseModel):
    limit: int
    offset: int
    total: int
    has_more: bool


class Page(BaseModel, Generic[T]):
    data: list[T]
    pagination: Pagination
