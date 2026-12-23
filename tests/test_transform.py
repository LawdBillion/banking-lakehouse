"""Cleaning rules and the Delta change-detecting upsert."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import pandas as pd
import pytest

from lakehouse.transform import cleaning as C
from lakehouse.transform.delta_store import DeltaStore, finalize
from lakehouse.transform.schemas import QUARANTINE, SILVER_CUSTOMERS

D = Decimal


@pytest.mark.parametrize("raw,expected", [
    ("R 1,250.50", D("1250.50")), ("1250.5", D("1250.50")), (99, D("99.00")), (12.345, D("12.35")),
    ("(12.00)", D("-12.00")), ("-5", D("-5.00")), ("ZAR 10", D("10.00")), (" 7 ", D("7.00")),
    ("abc", None), ("N/A", None), (None, None), ("", None), (float("nan"), None), (float("inf"), None),
    ("1e3", None), ("1.2.3", None), (True, None), ("9" * 20, None),
])
def test_parse_amount(raw, expected):
    assert C.parse_amount(raw) == expected


@pytest.mark.parametrize("raw,expected", [
    ("0825550123", "+27825550123"), ("+27 82 555 0123", "+27825550123"), ("27825550123", "+27825550123"),
    ("082-555-0123", "+27825550123"), ("0027825550123", "+27825550123"), ("12345", None), (None, None),
    ("", None), ("+1 415 555 0100", None),
])
def test_clean_phone(raw, expected):
    assert C.clean_phone(raw) == expected


def test_parse_ts_mixed_formats_and_garbage():
    s = pd.Series(["2026-03-04T10:00:00Z", "2026-03-04 10:00:00", "2026-03-04T12:00:00+02:00", "04/03/2026 10:15",
                   None, "garbage", "  "])
    out = C.parse_ts(s)
    assert out[0] == out[1] == out[2] == pd.Timestamp("2026-03-04 10:00", tz="UTC")  # offsets normalised to UTC
    assert out[3] == pd.Timestamp("2026-03-04 10:15", tz="UTC")  # day-first
    assert out[4:].isna().all()


def _txn(**over):
    base = {"transaction_id": "T00000001", "account_id": "A0000001", "txn_ts": "2026-01-01T10:00:00Z",
            "amount": "10.00", "txn_type": "DR", "channel": "pos", "merchant": "X", "currency": "zar",
            "status": "posted", "updated_at": "2026-01-01T10:00:00Z", "_batch_id": "b"}
    return {**base, **over}


def test_transactions_rules():
    rows = [
        _txn(),
        _txn(transaction_id="T00000002", amount="R 1,000.50", txn_type="credit"),
        _txn(transaction_id="T00000003", amount="-25", txn_type=None),           # negative + no type -> DEBIT 25
        _txn(transaction_id="T00000004", amount="N/A"),                          # rejected
        _txn(transaction_id="T00000005", amount="0"),                            # rejected
        _txn(transaction_id="T00000006", txn_type="??"),                         # rejected
        _txn(transaction_id="bad"),                                              # rejected
        _txn(transaction_id="T00000008", account_id=None),                       # rejected
        _txn(transaction_id="T00000009", txn_ts="nope"),                         # rejected
        _txn(transaction_id="T00000010", merchant=None, channel=None, currency=None, status=None),
        _txn(transaction_id="T00000011", updated_at="2026-01-01T10:00:00Z", amount="5"),
        _txn(transaction_id="T00000011", updated_at="2026-01-02T10:00:00Z", amount="6"),  # newer duplicate wins
    ]
    res = C.clean_transactions(pd.DataFrame(rows))
    st = res.stats
    assert st["rows_in"] == st["rows_clean"] + st["rows_rejected"] + st["duplicates_removed"] == 12
    assert st["rejected_by_reason"] == {"invalid_amount": 1, "non_positive_amount": 1, "invalid_txn_type": 1,
                                        "invalid_transaction_id": 1, "missing_account_id": 1, "invalid_txn_ts": 1}
    c = res.clean.set_index("transaction_id")
    assert c.loc["T00000001", "signed_amount"] == D("-10.00") and c.loc["T00000001", "currency"] == "ZAR"
    assert c.loc["T00000002", ["amount", "signed_amount", "txn_type"]].tolist() == [D("1000.50"), D("1000.50"), "CREDIT"]
    assert c.loc["T00000003", ["amount", "txn_type", "signed_amount"]].tolist() == [D("25.00"), "DEBIT", D("-25.00")]
    assert c.loc["T00000010", ["merchant", "channel", "currency", "status"]].tolist() == ["UNKNOWN", "UNKNOWN", "ZAR", "UNKNOWN"]
    assert c.loc["T00000011", "amount"] == D("6.00")
    assert c.loc["T00000001", "txn_date"] == date(2026, 1, 1)


def test_customers_rules():
    raw = pd.DataFrame([{
        "customer_id": " c000001 ", "first_name": "  thabo", "last_name": "VAN  DER merwe", "email": " Thabo@Example.COM ",
        "phone": "082 555 0123", "date_of_birth": "15/04/1990", "province": "gp", "segment": "premium",
        "kyc_status": "verified", "created_at": "2020-01-01T00:00:00Z", "updated_at": "2026-01-01T00:00:00Z", "_batch_id": "b"},
        {"customer_id": "C000002", "first_name": "A", "last_name": "B", "email": "not-an-email", "phone": "1",
         "date_of_birth": "1850-01-01", "province": None, "segment": None, "kyc_status": "weird",
         "created_at": "2020-01-01T00:00:00Z", "updated_at": "2026-01-01T00:00:00Z", "_batch_id": "b"},
        {"customer_id": "C000003", "first_name": None, "last_name": None, "email": None, "phone": None,
         "date_of_birth": None, "province": "x", "segment": "x", "kyc_status": "x",
         "created_at": None, "updated_at": "2026-01-01T00:00:00Z", "_batch_id": "b"},
        {"customer_id": "C000004", "first_name": "Ok", "last_name": "Ok", "email": None, "phone": None,
         "date_of_birth": "2012-01-01", "province": "x", "segment": "x", "kyc_status": "x",
         "created_at": None, "updated_at": "2026-01-01T00:00:00Z", "_batch_id": "b"}])
    res = C.clean_customers(raw)
    assert res.stats["rejected_by_reason"] == {"missing_name": 1}
    c = res.clean.set_index("customer_id")
    assert c.loc["C000001", ["full_name", "email", "phone", "province", "segment", "kyc_status"]].tolist() == [
        "Thabo Van Der Merwe", "thabo@example.com", "+27825550123", "Gauteng", "PREMIUM", "VERIFIED"]
    assert c.loc["C000001", "date_of_birth"] == date(1990, 4, 15)
    assert pd.isna(c.loc["C000002", "email"]) and pd.isna(c.loc["C000002", "phone"])  # invalid -> null, not guessed
    assert c.loc["C000002", "province"] == "Unknown" and c.loc["C000002", "kyc_status"] == "UNKNOWN"
    assert pd.isna(c.loc["C000002", "date_of_birth"]) and pd.isna(c.loc["C000004", "date_of_birth"])  # implausible / minor


def test_loans_flatten_nested_terms_and_reject_bad_principal():
    raw = pd.json_normalize([
        {"loan_id": "L0000001", "customer_id": "C000001", "account_id": None, "loan_type": "home", "principal": 100000,
         "outstanding_balance": 90000.5, "status": "Active ", "originated_on": "01/02/2020",
         "updated_at": "2026-01-01T00:00:00Z", "terms": {"interest_rate_pct": 11.5, "term_months": 240}},
        {"loan_id": "L0000002", "customer_id": "C000001", "loan_type": "home", "principal": -5, "outstanding_balance": 1,
         "status": "ACTIVE", "originated_on": "2020-01-01", "updated_at": "2026-01-01T00:00:00Z",
         "terms": {"interest_rate_pct": 11.5, "term_months": 24}}], sep="_")
    raw["_batch_id"] = "b"
    res = C.clean_loans(raw)
    assert res.stats["rejected_by_reason"] == {"invalid_principal": 1}
    row = res.clean.iloc[0]
    assert (row.status, row.interest_rate_pct, row.term_months, row.originated_on) == ("ACTIVE", 11.5, 240, date(2020, 2, 1))


def test_missing_values_do_not_crash_any_cleaner():
    """Regression: pandas 3 represents missing strings as NaN (truthy), which once crashed the cleaners."""
    empty = pd.DataFrame({"_batch_id": ["b", "b"]})
    for fn in C.CLEANERS.values():
        res = fn(empty)
        assert res.stats["rows_in"] == 2 and res.stats["rows_clean"] == 0 and res.stats["rows_rejected"] == 2


# ---------------------------------------------------------------- Delta upsert
def _cust(i, phone="+27825550123", updated="2026-01-01T00:00:00Z", **over):
    row = {"customer_id": f"C{i:06d}", "first_name": "A", "last_name": "B", "full_name": "A B", "email": "a@b.co",
           "phone": phone, "date_of_birth": date(1990, 1, 1), "province": "Gauteng", "segment": "RETAIL",
           "kyc_status": "VERIFIED", "created_at": pd.Timestamp("2020-01-01", tz="UTC"),
           "updated_at": pd.Timestamp(updated), **over}
    return row


def _frame(rows, run="r1"):
    return finalize(pd.DataFrame(rows), SILVER_CUSTOMERS, run, pd.Timestamp("2026-06-01", tz="UTC"))


def test_upsert_insert_update_unchanged_stale(tmp_path):
    store = DeltaStore(tmp_path)
    spec = SILVER_CUSTOMERS
    r = store.upsert(spec, _frame([_cust(1), _cust(2), _cust(3)]))
    assert (r.inserted, r.updated, r.unchanged) == (3, 0, 0)
    v0 = store.version(spec)

    # identical replay -> nothing written, no new Delta version
    r = store.upsert(spec, _frame([_cust(1), _cust(2), _cust(3)]))
    assert (r.inserted, r.updated, r.unchanged) == (0, 0, 3) and store.version(spec) == v0

    # touch-only (updated_at moves, business values identical) is NOT a change
    r = store.upsert(spec, _frame([_cust(1, updated="2026-02-01T00:00:00Z")]))
    assert (r.updated, r.unchanged) == (0, 1) and store.version(spec) == v0

    # real change + new row in one batch
    r = store.upsert(spec, _frame([_cust(2, phone="+27820000000", updated="2026-02-01T00:00:00Z"), _cust(4)]))
    assert (r.inserted, r.updated, r.unchanged) == (1, 1, 0) and store.version(spec) == v0 + 1
    df = store.read(spec).set_index("customer_id")
    assert df.loc["C000002", "phone"] == "+27820000000" and len(df) == 4

    # late / out-of-order older version must not overwrite newer data
    r = store.upsert(spec, _frame([_cust(2, phone="+27811111111", updated="2026-01-15T00:00:00Z")]))
    assert (r.stale_skipped, r.updated) == (1, 0)
    assert store.read(spec).set_index("customer_id").loc["C000002", "phone"] == "+27820000000"


def test_upsert_rejects_duplicate_keys_in_batch(tmp_path):
    with pytest.raises(ValueError, match="duplicate keys"):
        DeltaStore(tmp_path).upsert(SILVER_CUSTOMERS, _frame([_cust(1), _cust(1, phone="+27800000000")]))


def test_changed_since_filters_on_lake_watermark(tmp_path):
    store = DeltaStore(tmp_path)
    store.upsert(SILVER_CUSTOMERS, finalize(pd.DataFrame([_cust(1)]), SILVER_CUSTOMERS, "r1", pd.Timestamp("2026-06-01", tz="UTC")))
    store.upsert(SILVER_CUSTOMERS, finalize(pd.DataFrame([_cust(2)]), SILVER_CUSTOMERS, "r2", pd.Timestamp("2026-06-02", tz="UTC")))
    assert set(store.changed_since(SILVER_CUSTOMERS, pd.Timestamp("2026-06-01", tz="UTC"))["customer_id"]) == {"C000002"}
    assert len(store.changed_since(SILVER_CUSTOMERS, None)) == 2


def test_quarantine_replace_where_is_idempotent(tmp_path):
    store = DeltaStore(tmp_path)
    q = lambda n: pd.DataFrame({"entity": "x", "batch_id": "b1", "run_id": "r", "reason": "bad", "record_json": "{}",
                                "quarantined_at": pd.Timestamp("2026-01-01", tz="UTC")}, index=range(n))
    other = q(1).assign(entity="y", batch_id="b9")
    store.append(QUARANTINE, other)
    for _ in range(3):  # re-processing the same batch must replace, never accumulate
        store.replace_where(QUARANTINE, q(2), "entity = 'x' AND batch_id IN ('b1')")
    df = store.read(QUARANTINE)
    assert (df["entity"] == "x").sum() == 2 and (df["entity"] == "y").sum() == 1
    store.replace_where(QUARANTINE, q(0), "entity = 'x' AND batch_id IN ('b1')")
    assert (store.read(QUARANTINE)["entity"] == "x").sum() == 0


def test_maintenance_runs(tmp_path):
    store = DeltaStore(tmp_path)
    store.upsert(SILVER_CUSTOMERS, _frame([_cust(1)]))
    out = store.maintenance(SILVER_CUSTOMERS, dry_run=True)
    assert "vacuum_candidates" in out
