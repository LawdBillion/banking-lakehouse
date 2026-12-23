"""Explicit table contracts for the silver, gold and quarantine layers.

Schemas are declared once and enforced on every write (types are cast to these Arrow schemas
before touching Delta), so an all-null column in one batch can never silently change a type.
Money is DECIMAL(18,2) end-to-end - never float.
"""

from __future__ import annotations

from dataclasses import dataclass

import pandas as pd
import pyarrow as pa

TS = pa.timestamp("us", tz="UTC")
DEC = pa.decimal128(18, 2)
STR, DATE, I64 = pa.string(), pa.date32(), pa.int64()


def _f(name: str, typ: pa.DataType) -> pa.Field:
    return pa.field(name, typ)


SILVER_LINEAGE = (_f("_run_id", STR), _f("_batch_id", STR), _f("_lake_updated_at", TS), _f("row_hash", STR))
GOLD_LINEAGE = (_f("_run_id", STR), _f("_lake_updated_at", TS), _f("row_hash", STR))


@dataclass(frozen=True)
class TableSpec:
    layer: str
    name: str
    key: tuple[str, ...]
    fields: tuple[pa.Field, ...]
    order_col: str | None = "updated_at"  # newer-wins / stale-write protection
    hash_exclude: tuple[str, ...] = ("updated_at",)  # no-op "touches" must not count as changes

    @property
    def full_name(self) -> str:
        return f"{self.layer}_{self.name}"

    @property
    def lineage(self) -> tuple[pa.Field, ...]:
        return SILVER_LINEAGE if self.layer == "silver" else GOLD_LINEAGE

    @property
    def schema(self) -> pa.Schema:
        return pa.schema(list(self.fields) + list(self.lineage))

    @property
    def business_cols(self) -> list[str]:
        return [f.name for f in self.fields]

    @property
    def hash_cols(self) -> list[str]:
        return [c for c in self.business_cols if c not in self.hash_exclude]


SILVER_CUSTOMERS = TableSpec("silver", "customers", ("customer_id",), (
    _f("customer_id", STR), _f("first_name", STR), _f("last_name", STR), _f("full_name", STR), _f("email", STR),
    _f("phone", STR), _f("date_of_birth", DATE), _f("province", STR), _f("segment", STR), _f("kyc_status", STR),
    _f("created_at", TS), _f("updated_at", TS)))

SILVER_ACCOUNTS = TableSpec("silver", "accounts", ("account_id",), (
    _f("account_id", STR), _f("customer_id", STR), _f("account_type", STR), _f("currency", STR),
    _f("balance", DEC), _f("status", STR), _f("opened_at", TS), _f("updated_at", TS)))

SILVER_TRANSACTIONS = TableSpec("silver", "transactions", ("transaction_id",), (
    _f("transaction_id", STR), _f("account_id", STR), _f("txn_ts", TS), _f("txn_date", DATE), _f("amount", DEC),
    _f("txn_type", STR), _f("signed_amount", DEC), _f("currency", STR), _f("channel", STR), _f("merchant", STR),
    _f("status", STR), _f("updated_at", TS)))

SILVER_PAYMENTS = TableSpec("silver", "payments", ("payment_id",), (
    _f("payment_id", STR), _f("account_id", STR), _f("beneficiary_name", STR), _f("beneficiary_account", STR),
    _f("amount", DEC), _f("currency", STR), _f("payment_method", STR), _f("status", STR),
    _f("payment_date", DATE), _f("updated_at", TS)))

SILVER_LOANS = TableSpec("silver", "loans", ("loan_id",), (
    _f("loan_id", STR), _f("customer_id", STR), _f("account_id", STR), _f("loan_type", STR),
    _f("principal", DEC), _f("outstanding_balance", DEC), _f("interest_rate_pct", pa.float64()),
    _f("term_months", pa.int32()), _f("status", STR), _f("originated_on", DATE), _f("updated_at", TS)))

GOLD_CUSTOMER_360 = TableSpec("gold", "customer_360", ("customer_id",), (
    _f("customer_id", STR), _f("full_name", STR), _f("province", STR), _f("segment", STR), _f("kyc_status", STR),
    _f("accounts_total", I64), _f("accounts_open", I64), _f("total_balance_zar", DEC), _f("loans_active", I64),
    _f("loans_outstanding_zar", DEC), _f("lifetime_txn_count", I64), _f("lifetime_debits", DEC),
    _f("lifetime_credits", DEC), _f("last_txn_at", TS)), order_col=None, hash_exclude=())

GOLD_ACCOUNT_SUMMARY = TableSpec("gold", "account_summary", ("account_id",), (
    _f("account_id", STR), _f("customer_id", STR), _f("account_type", STR), _f("status", STR),
    _f("balance", DEC), _f("txn_count", I64), _f("total_debits", DEC), _f("total_credits", DEC),
    _f("last_txn_at", TS)), order_col=None, hash_exclude=())

GOLD_DAILY_TRANSACTIONS = TableSpec("gold", "daily_transactions", ("txn_date", "channel"), (
    _f("txn_date", DATE), _f("channel", STR), _f("posted_count", I64), _f("pending_count", I64),
    _f("debit_total", DEC), _f("credit_total", DEC)), order_col=None, hash_exclude=())

QUARANTINE = TableSpec("quarantine", "records", (), (
    _f("entity", STR), _f("batch_id", STR), _f("run_id", STR), _f("reason", STR), _f("record_json", STR),
    _f("quarantined_at", TS), _f("attempts", I64)), order_col=None, hash_exclude=())

SILVER = {s.name: s for s in (SILVER_CUSTOMERS, SILVER_ACCOUNTS, SILVER_TRANSACTIONS, SILVER_PAYMENTS, SILVER_LOANS)}
GOLD = {s.name: s for s in (GOLD_CUSTOMER_360, GOLD_ACCOUNT_SUMMARY, GOLD_DAILY_TRANSACTIONS)}
ALL_SPECS = {**{s.full_name: s for s in SILVER.values()}, **{s.full_name: s for s in GOLD.values()}}


def to_arrow(df: pd.DataFrame, spec: TableSpec) -> pa.Table:
    """Cast a DataFrame to the table's exact Arrow schema (missing columns become null)."""
    schema = spec.schema
    arrays = []
    for field in schema:
        if field.name in df.columns:
            arrays.append(pa.Array.from_pandas(df[field.name], type=field.type, safe=False))
        else:
            arrays.append(pa.nulls(len(df), type=field.type))
    return pa.Table.from_arrays(arrays, schema=schema)
