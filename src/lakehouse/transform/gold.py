"""Silver -> gold: curated, business-ready aggregates, built INCREMENTALLY.

Instead of recomputing every customer on every run, we ask silver "which rows changed since the
last successful gold build?" (`_lake_updated_at > watermark`), work out which customers / accounts /
dates those changes touch, recompute ONLY those, and upsert them. Rows whose recomputed values are
identical are skipped by the hash check, so unchanged customers cost nothing to write.

Design choice: gold metrics are lifetime/current-state, never "last 30 days". A rolling window moves
with the clock, so incremental recomputation of only the touched keys would leave untouched
customers stale. Time-windowed KPIs belong in the BI layer (Power BI) on top of daily_transactions.
Money is aggregated as integer cents so the sums are exact.
"""

from __future__ import annotations

import logging
from decimal import Decimal

import pandas as pd

from lakehouse.transform.delta_store import DeltaStore, UpsertResult, finalize
from lakehouse.transform.schemas import (
    GOLD_ACCOUNT_SUMMARY,
    GOLD_CUSTOMER_360,
    GOLD_DAILY_TRANSACTIONS,
    SILVER_ACCOUNTS,
    SILVER_CUSTOMERS,
    SILVER_LOANS,
    SILVER_TRANSACTIONS,
)

log = logging.getLogger(__name__)
ZERO = Decimal("0.00")


def _cents(s: pd.Series) -> pd.Series:
    return pd.Series([0 if (d is None or pd.isna(d)) else int(d * 100) for d in s], index=s.index, dtype="int64")


def _money(cents) -> Decimal:
    return (Decimal(int(cents)) / 100).quantize(Decimal("0.01"))


def build_gold(store: DeltaStore, run_id: str, stamp: pd.Timestamp, since: pd.Timestamp | None) -> dict:
    changed = {
        "customers": store.changed_since(SILVER_CUSTOMERS, since, ["customer_id"]),
        "accounts": store.changed_since(SILVER_ACCOUNTS, since, ["account_id", "customer_id"]),
        "loans": store.changed_since(SILVER_LOANS, since, ["customer_id"]),
        "transactions": store.changed_since(SILVER_TRANSACTIONS, since, ["account_id", "txn_date"]),
    }
    affected_accounts = set(changed["transactions"]["account_id"]) | set(changed["accounts"]["account_id"])
    acct_owner = store.read(SILVER_ACCOUNTS, columns=["account_id", "customer_id"]) if affected_accounts \
        else pd.DataFrame(columns=["account_id", "customer_id"])
    owner_of = dict(zip(acct_owner["account_id"], acct_owner["customer_id"]))
    customers = (set(changed["customers"]["customer_id"]) | set(changed["accounts"]["customer_id"])
                 | set(changed["loans"]["customer_id"]) | {owner_of[a] for a in affected_accounts if a in owner_of})
    dates = set(changed["transactions"]["txn_date"])
    summary = {"customers_recomputed": len(customers), "accounts_recomputed": 0, "dates_recomputed": len(dates)}
    results: dict[str, UpsertResult] = {}

    if customers:
        cust = store.read(SILVER_CUSTOMERS, columns=["customer_id", "full_name", "province", "segment", "kyc_status"],
                          where=[("customer_id", "isin", customers)])
        acc = store.read(SILVER_ACCOUNTS, columns=["account_id", "customer_id", "account_type", "currency", "balance",
                                                   "status"], where=[("customer_id", "isin", customers)])
        loans = store.read(SILVER_LOANS, columns=["customer_id", "status", "outstanding_balance"],
                           where=[("customer_id", "isin", customers)])
        txn = store.read(SILVER_TRANSACTIONS, columns=["account_id", "txn_ts", "amount", "txn_type", "status"],
                         where=[("account_id", "isin", set(acc["account_id"]))]) if not acc.empty else pd.DataFrame(
                             columns=["account_id", "txn_ts", "amount", "txn_type", "status"])
        summary["accounts_recomputed"] = len(acc)

        # ---- per-account transaction aggregates (POSTED only), exact cents
        posted = txn[txn["status"] == "POSTED"].copy()
        posted["cents"] = _cents(posted["amount"])
        posted["debit"] = posted["cents"].where(posted["txn_type"] == "DEBIT", 0)
        posted["credit"] = posted["cents"].where(posted["txn_type"] == "CREDIT", 0)
        per_acct = posted.groupby("account_id").agg(txn_count=("cents", "size"), debit=("debit", "sum"),
                                                    credit=("credit", "sum"), last_txn_at=("txn_ts", "max"))
        a = acc.merge(per_acct, left_on="account_id", right_index=True, how="left")
        a[["txn_count", "debit", "credit"]] = a[["txn_count", "debit", "credit"]].fillna(0).astype("int64")

        acct_summary = pd.DataFrame({
            "account_id": a["account_id"], "customer_id": a["customer_id"], "account_type": a["account_type"],
            "status": a["status"], "balance": a["balance"], "txn_count": a["txn_count"],
            "total_debits": a["debit"].map(_money), "total_credits": a["credit"].map(_money),
            "last_txn_at": a["last_txn_at"]})
        results["account_summary"] = store.upsert(
            GOLD_ACCOUNT_SUMMARY, finalize(acct_summary, GOLD_ACCOUNT_SUMMARY, run_id, stamp))

        # ---- customer 360
        a["bal_cents"] = _cents(a["balance"])
        is_open = a["status"] != "CLOSED"
        a["open_flag"] = is_open.astype("int64")
        a["zar_open_bal"] = a["bal_cents"].where(is_open & (a["currency"] == "ZAR"), 0)
        by_cust = a.groupby("customer_id").agg(
            accounts_total=("account_id", "size"), accounts_open=("open_flag", "sum"),
            bal=("zar_open_bal", "sum"), lifetime_txn_count=("txn_count", "sum"), debit=("debit", "sum"),
            credit=("credit", "sum"), last_txn_at=("last_txn_at", "max"))
        loans["out_cents"] = _cents(loans["outstanding_balance"])
        live = loans[loans["status"].isin(["ACTIVE", "ARREARS"])]
        by_loan = live.groupby("customer_id").agg(loans_active=("status", "size"), loan_out=("out_cents", "sum"))
        c360 = cust.merge(by_cust, left_on="customer_id", right_index=True, how="left") \
                   .merge(by_loan, left_on="customer_id", right_index=True, how="left")
        for col in ("accounts_total", "accounts_open", "bal", "lifetime_txn_count", "debit", "credit", "loans_active",
                    "loan_out"):
            c360[col] = c360[col].fillna(0).astype("int64")
        c360 = pd.DataFrame({
            "customer_id": c360["customer_id"], "full_name": c360["full_name"], "province": c360["province"],
            "segment": c360["segment"], "kyc_status": c360["kyc_status"], "accounts_total": c360["accounts_total"],
            "accounts_open": c360["accounts_open"], "total_balance_zar": c360["bal"].map(_money),
            "loans_active": c360["loans_active"], "loans_outstanding_zar": c360["loan_out"].map(_money),
            "lifetime_txn_count": c360["lifetime_txn_count"], "lifetime_debits": c360["debit"].map(_money),
            "lifetime_credits": c360["credit"].map(_money), "last_txn_at": c360["last_txn_at"]})
        results["customer_360"] = store.upsert(GOLD_CUSTOMER_360, finalize(c360, GOLD_CUSTOMER_360, run_id, stamp))

    if dates:
        day = store.read(SILVER_TRANSACTIONS, columns=["txn_date", "channel", "amount", "txn_type", "status"],
                        where=[("txn_date", "isin", dates)])
        day["cents"] = _cents(day["amount"])
        day["posted"] = (day["status"] == "POSTED").astype("int64")
        day["pending"] = (day["status"] == "PENDING").astype("int64")
        posted = day["posted"] == 1
        day["debit"] = day["cents"].where(posted & (day["txn_type"] == "DEBIT"), 0)
        day["credit"] = day["cents"].where(posted & (day["txn_type"] == "CREDIT"), 0)
        g = day.groupby(["txn_date", "channel"], as_index=False).agg(
            posted_count=("posted", "sum"), pending_count=("pending", "sum"), debit=("debit", "sum"),
            credit=("credit", "sum"))
        daily = pd.DataFrame({"txn_date": g["txn_date"], "channel": g["channel"], "posted_count": g["posted_count"],
                              "pending_count": g["pending_count"], "debit_total": g["debit"].map(_money),
                              "credit_total": g["credit"].map(_money)})
        results["daily_transactions"] = store.upsert(
            GOLD_DAILY_TRANSACTIONS, finalize(daily, GOLD_DAILY_TRANSACTIONS, run_id, stamp))

    summary["tables"] = {k: v.to_dict() for k, v in results.items()}
    log.info("gold: recomputed %d customers / %d accounts / %d dates | %s", summary["customers_recomputed"],
             summary["accounts_recomputed"], summary["dates_recomputed"],
             {k: (v.inserted, v.updated, v.unchanged) for k, v in results.items()})
    return summary
