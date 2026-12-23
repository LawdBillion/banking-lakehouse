"""Cleaning + standardisation rules (raw -> silver-ready), one function per entity.

Policy, applied consistently:
  REJECT (-> quarantine with a reason)  when a record is unusable: bad/missing primary key,
         unparseable amount or timestamp, invalid business values (non-positive amounts...).
  FIX / DEFAULT (counted in stats)       when a value is recoverable: casing, whitespace, phone
         format, currency symbols, missing optional attributes get explicit defaults ("UNKNOWN").
  DEDUPE                                 keep the row with the latest `updated_at` per key.
  NEVER silently drop a row: rows_in == rows_clean + rows_rejected + duplicates_removed.

Conventions: timestamps without an offset are treated as UTC; ambiguous day/month dates are read
day-first (South African convention); money is Decimal(18,2); `txn_date` is the UTC date.
"""

from __future__ import annotations

import json
import math
import re
from collections import Counter
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

import pandas as pd

CENT = Decimal("0.01")
_NUM = re.compile(r"^-?\d+(\.\d+)?$")
_EMAIL = re.compile(r"^[a-z0-9._%+\-]+@[a-z0-9.\-]+\.[a-z]{2,}$")


@dataclass
class CleanResult:
    clean: pd.DataFrame
    rejected: pd.DataFrame  # reason, record_json, _batch_id
    stats: dict


# --------------------------------------------------------------------------- primitives
def is_missing(v) -> bool:
    return v is None or v is pd.NA or v is pd.NaT or (isinstance(v, float) and math.isnan(v))


def norm_str(s: pd.Series, *, upper: bool = False, default: str | None = None) -> pd.Series:
    """Strip; blank/missing -> `default`. NOTE: missing values come back as NaN under pandas 3, which is
    truthy, so every check in this module uses is_missing() rather than `if v`."""
    def f(v):
        if is_missing(v):
            return default
        t = str(v).strip()
        if not t:
            return default
        return t.upper() if upper else t
    return s.map(f)


blank_to_none = norm_str


def parse_amount(v) -> Decimal | None:
    """'R 1,250.50' / '1250.5' / 1250.5 / '(12.00)' -> Decimal('1250.50'); garbage -> None."""
    if is_missing(v) or isinstance(v, bool):
        return None
    try:
        if isinstance(v, (int, float, Decimal)):
            if isinstance(v, float) and not math.isfinite(v):
                return None
            d = Decimal(str(v))
        else:
            s = str(v).strip().upper().replace("ZAR", "").replace("R", "").replace(",", "")
            s = re.sub(r"[\s ]", "", s)
            if s.startswith("(") and s.endswith(")"):
                s = "-" + s[1:-1]
            if not _NUM.match(s):
                return None
            d = Decimal(s)
        if abs(d) >= Decimal("1e15"):
            return None
        return d.quantize(CENT, rounding=ROUND_HALF_UP)
    except (InvalidOperation, ValueError):
        return None


def parse_ts(s: pd.Series) -> pd.Series:
    """Mixed-format timestamps -> UTC. ISO-8601 fast path first, then a day-first fallback."""
    s = blank_to_none(s)
    out = pd.to_datetime(s, format="ISO8601", errors="coerce", utc=True)
    todo = out.isna() & s.notna()
    if todo.any():
        fb = pd.to_datetime(s[todo], format="mixed", dayfirst=True, errors="coerce", utc=True)
        out = out.fillna(fb.reindex(out.index))
    return out


def to_date(ts: pd.Series) -> pd.Series:
    return pd.Series([None if pd.isna(x) else x.date() for x in ts], index=ts.index, dtype=object)


def map_enum(s: pd.Series, mapping: dict[str, str], default: str | None) -> pd.Series:
    def f(v):
        if is_missing(v) or not str(v).strip():
            return default
        return mapping.get(re.sub(r"[\s\-]+", "_", str(v).strip().lower()), default)
    return s.map(f)


def clean_phone(v) -> str | None:
    """South African numbers -> E.164 (+27XXXXXXXXX); anything else invalid -> None."""
    if is_missing(v):
        return None
    d = re.sub(r"\D", "", str(v))
    if d.startswith("0027"):
        d = d[2:]
    if d.startswith("27") and len(d) == 11:
        return "+" + d
    if d.startswith("0") and len(d) == 10:
        return "+27" + d[1:]
    if len(d) == 9:
        return "+27" + d
    return None


def clean_email(v) -> str | None:
    if is_missing(v):
        return None
    e = str(v).strip().lower()
    return e if _EMAIL.match(e) else None


def clean_name(v) -> str | None:
    if is_missing(v) or not str(v).strip():
        return None
    return re.sub(r"\s+", " ", str(v).strip()).title()


def ensure_cols(raw: pd.DataFrame, cols: list[str]) -> pd.DataFrame:
    df = raw.reset_index(drop=True).copy()
    for c in cols:
        if c not in df.columns:
            df[c] = None
    return df


def raw_to_json(row: pd.Series) -> str:
    """The record exactly as it arrived (minus our batch tag) - what quarantine stores and replay re-reads."""
    row = row.drop("_batch_id", errors="ignore")
    return json.dumps({k: (None if is_missing(v) else v) for k, v in row.items()}, default=str, ensure_ascii=False)


class Rejects:
    """Collects the FIRST rejection reason per row (rule order = priority)."""

    def __init__(self) -> None:
        self.reasons: dict[int, str] = {}

    def add(self, mask: pd.Series, reason: str) -> None:
        for idx in mask.fillna(False).astype(bool)[lambda m: m].index:
            self.reasons.setdefault(idx, reason)


def finish(raw: pd.DataFrame, work: pd.DataFrame, rej: Rejects, key: str, out_cols: list[str],
           extra_stats: dict | None = None) -> CleanResult:
    rej_idx = [i for i in work.index if i in rej.reasons]
    records = [raw_to_json(raw.loc[i]) for i in rej_idx]
    rejected = pd.DataFrame({"reason": [rej.reasons[i] for i in rej_idx], "record_json": records,
                             "_batch_id": [raw.loc[i, "_batch_id"] for i in rej_idx]})
    ok = work[~work.index.isin(rej_idx)]
    before = len(ok)
    ok = ok.sort_values("updated_at", kind="stable").drop_duplicates(key, keep="last")
    ok = ok.assign(_raw_json=[raw_to_json(raw.loc[i]) for i in ok.index])  # original record, for orphan replay
    clean = ok[out_cols + ["_batch_id", "_raw_json"]].reset_index(drop=True)
    stats = {"rows_in": len(raw), "rows_clean": len(clean), "rows_rejected": len(rejected),
             "duplicates_removed": before - len(ok),
             "rejected_by_reason": dict(Counter(rej.reasons[i] for i in rej_idx))}
    stats.update(extra_stats or {})
    return CleanResult(clean, rejected, stats)


def _id_ok(s: pd.Series, pattern: str) -> tuple[pd.Series, pd.Series]:
    ids = norm_str(s, upper=True)
    rx = re.compile(pattern)
    return ids, ids.map(lambda v: (not is_missing(v)) and bool(rx.match(v)))


# --------------------------------------------------------------------------- customers
PROVINCES = {"gauteng": "Gauteng", "gp": "Gauteng", "western_cape": "Western Cape", "wc": "Western Cape",
             "kwazulu_natal": "KwaZulu-Natal", "kzn": "KwaZulu-Natal", "eastern_cape": "Eastern Cape",
             "ec": "Eastern Cape", "limpopo": "Limpopo", "lp": "Limpopo", "mpumalanga": "Mpumalanga",
             "mp": "Mpumalanga", "north_west": "North West", "nw": "North West", "free_state": "Free State",
             "fs": "Free State", "northern_cape": "Northern Cape", "nc": "Northern Cape"}
SEGMENTS = {"retail": "RETAIL", "premium": "PREMIUM", "business": "BUSINESS"}
KYC = {"verified": "VERIFIED", "pending": "PENDING", "expired": "EXPIRED", "rejected": "REJECTED"}


def clean_customers(raw: pd.DataFrame) -> CleanResult:
    cols = ["customer_id", "first_name", "last_name", "email", "phone", "date_of_birth", "province", "segment",
            "kyc_status", "created_at", "updated_at"]
    raw = ensure_cols(raw, cols + ["_batch_id"])
    w, rej = raw.copy(), Rejects()
    w["customer_id"], id_ok = _id_ok(w["customer_id"], r"^C\d{6}$")
    w["updated_at"], w["created_at"] = parse_ts(w["updated_at"]), parse_ts(w["created_at"])
    w["first_name"], w["last_name"] = w["first_name"].map(clean_name), w["last_name"].map(clean_name)
    rej.add(~id_ok, "invalid_customer_id")
    rej.add(w["updated_at"].isna(), "invalid_updated_at")
    rej.add(w["first_name"].isna() & w["last_name"].isna(), "missing_name")

    w["full_name"] = [" ".join(p for p in (f, l) if not is_missing(p)) or None for f, l in zip(w["first_name"], w["last_name"])]
    raw_email_present = blank_to_none(w["email"]).notna()
    w["email"] = w["email"].map(clean_email)
    raw_phone_present = blank_to_none(w["phone"]).notna()
    w["phone"] = w["phone"].map(clean_phone)
    dob = parse_ts(w["date_of_birth"])
    plausible = (dob >= pd.Timestamp("1900-01-01", tz="UTC")) & (dob <= (w["updated_at"] - pd.DateOffset(years=18)))
    raw_dob_present = blank_to_none(w["date_of_birth"]).notna()
    w["date_of_birth"] = to_date(dob.where(plausible))
    prov_missing = blank_to_none(w["province"]).isna()
    w["province"] = map_enum(w["province"], PROVINCES, "Unknown")
    seg_missing = blank_to_none(w["segment"]).isna()
    w["segment"] = map_enum(w["segment"], SEGMENTS, "RETAIL")
    w["kyc_status"] = map_enum(w["kyc_status"], KYC, "UNKNOWN")

    extra = {"invalid_emails_nulled": int((raw_email_present & w["email"].isna()).sum()),
             "invalid_phones_nulled": int((raw_phone_present & w["phone"].isna()).sum()),
             "implausible_dob_nulled": int((raw_dob_present & pd.Series([is_missing(d) for d in w["date_of_birth"]], index=w.index)).sum()),
             "province_defaulted_unknown": int(prov_missing.sum()), "segment_defaulted_retail": int(seg_missing.sum())}
    out = ["customer_id", "first_name", "last_name", "full_name", "email", "phone", "date_of_birth", "province",
           "segment", "kyc_status", "created_at", "updated_at"]
    return finish(raw, w, rej, "customer_id", out, extra)


# --------------------------------------------------------------------------- accounts
ACCOUNT_TYPES = {"cheque": "CHEQUE", "checking": "CHEQUE", "current": "CHEQUE", "transactional": "CHEQUE",
                 "savings": "SAVINGS", "credit_card": "CREDIT_CARD", "cc": "CREDIT_CARD"}
ACCOUNT_STATUS = {"active": "ACTIVE", "dormant": "DORMANT", "closed": "CLOSED", "frozen": "FROZEN"}


def clean_accounts(raw: pd.DataFrame) -> CleanResult:
    cols = ["account_id", "customer_id", "account_type", "currency", "balance", "status", "opened_at", "updated_at"]
    raw = ensure_cols(raw, cols + ["_batch_id"])
    w, rej = raw.copy(), Rejects()
    w["account_id"], acc_ok = _id_ok(w["account_id"], r"^A\d{7}$")
    w["customer_id"], cust_ok = _id_ok(w["customer_id"], r"^C\d{6}$")
    w["updated_at"], w["opened_at"] = parse_ts(w["updated_at"]), parse_ts(w["opened_at"])
    rej.add(~acc_ok, "invalid_account_id")
    rej.add(~cust_ok, "invalid_customer_id")
    rej.add(w["updated_at"].isna(), "invalid_updated_at")
    w["account_type"] = map_enum(w["account_type"], ACCOUNT_TYPES, "OTHER")
    cur_missing = blank_to_none(w["currency"]).isna()
    w["currency"] = norm_str(w["currency"], upper=True, default="ZAR")
    bal_present = blank_to_none(w["balance"]).notna()
    w["balance"] = w["balance"].map(parse_amount)
    bal_null = pd.Series([is_missing(b) for b in w["balance"]], index=w.index)
    w["status"] = map_enum(w["status"], ACCOUNT_STATUS, "UNKNOWN")
    extra = {"currency_defaulted_zar": int(cur_missing.sum()), "balance_missing_or_invalid": int((bal_null).sum()),
             "balance_unparseable": int((bal_present & bal_null).sum())}
    return finish(raw, w, rej, "account_id", cols, extra)


# --------------------------------------------------------------------------- transactions
TXN_TYPES = {"debit": "DEBIT", "dr": "DEBIT", "d": "DEBIT", "credit": "CREDIT", "cr": "CREDIT", "c": "CREDIT"}
CHANNELS = {"pos": "POS", "online": "ONLINE", "atm": "ATM", "eft": "EFT", "branch": "BRANCH",
            "debit_order": "DEBIT_ORDER"}
TXN_STATUS = {"posted": "POSTED", "pending": "PENDING", "reversed": "REVERSED"}


def clean_transactions(raw: pd.DataFrame) -> CleanResult:
    cols = ["transaction_id", "account_id", "txn_ts", "amount", "txn_type", "channel", "merchant", "currency",
            "status", "updated_at"]
    raw = ensure_cols(raw, cols + ["_batch_id"])
    w, rej = raw.copy(), Rejects()
    w["transaction_id"], tid_ok = _id_ok(w["transaction_id"], r"^T\d{8}$")
    w["account_id"] = norm_str(w["account_id"], upper=True)
    w["txn_ts"], w["updated_at"] = parse_ts(w["txn_ts"]), parse_ts(w["updated_at"])
    amount = w["amount"].map(parse_amount)
    amt_null = pd.Series([is_missing(a) for a in amount], index=w.index)
    mapped_type = map_enum(w["txn_type"], TXN_TYPES, None)
    negative = pd.Series([(not is_missing(a)) and a < 0 for a in amount], index=w.index)
    w["txn_type"] = pd.Series([t if not is_missing(t) else ("DEBIT" if neg else None) for t, neg in zip(mapped_type, negative)],
                              index=w.index)
    w["amount"] = pd.Series([abs(a) if not is_missing(a) else None for a in amount], index=w.index, dtype=object)
    zero = pd.Series([(not is_missing(a)) and a == 0 for a in w["amount"]], index=w.index)

    rej.add(~tid_ok, "invalid_transaction_id")
    rej.add(w["account_id"].isna(), "missing_account_id")
    rej.add(w["updated_at"].isna(), "invalid_updated_at")
    rej.add(w["txn_ts"].isna(), "invalid_txn_ts")
    rej.add(amt_null, "invalid_amount")
    rej.add(zero, "non_positive_amount")
    rej.add(w["txn_type"].isna(), "invalid_txn_type")

    w["txn_date"] = to_date(w["txn_ts"])
    w["signed_amount"] = pd.Series([(-a if t == "DEBIT" else a) if not is_missing(a) else None
                                    for a, t in zip(w["amount"], w["txn_type"])], index=w.index, dtype=object)
    cur_missing = blank_to_none(w["currency"]).isna()
    w["currency"] = norm_str(w["currency"], upper=True, default="ZAR")
    w["channel"] = map_enum(w["channel"], CHANNELS, "UNKNOWN")
    merch_missing = blank_to_none(w["merchant"]).isna()
    w["merchant"] = norm_str(w["merchant"], default="UNKNOWN")
    w["status"] = map_enum(w["status"], TXN_STATUS, "UNKNOWN")
    extra = {"negative_amounts_normalised": int(negative.sum()), "merchant_defaulted_unknown": int(merch_missing.sum()),
             "currency_defaulted_zar": int(cur_missing.sum())}
    out = ["transaction_id", "account_id", "txn_ts", "txn_date", "amount", "txn_type", "signed_amount", "currency",
           "channel", "merchant", "status", "updated_at"]
    return finish(raw, w, rej, "transaction_id", out, extra)


# --------------------------------------------------------------------------- payments
PAY_STATUS = {"completed": "COMPLETED", "complete": "COMPLETED", "paid": "COMPLETED", "success": "COMPLETED",
              "pending": "PENDING", "failed": "FAILED", "declined": "FAILED", "reversed": "REVERSED"}
PAY_METHOD = {"eft": "EFT", "debit_order": "DEBIT_ORDER", "rtc": "RTC", "payshap": "PAYSHAP"}


def clean_payments(raw: pd.DataFrame) -> CleanResult:
    cols = ["payment_id", "account_id", "beneficiary_name", "beneficiary_account", "amount", "currency",
            "payment_method", "status", "payment_date", "updated_at"]
    raw = ensure_cols(raw, cols + ["_batch_id"])
    w, rej = raw.copy(), Rejects()
    w["payment_id"], pid_ok = _id_ok(w["payment_id"], r"^P\d{8}$")
    w["account_id"] = norm_str(w["account_id"], upper=True)
    w["updated_at"], pdate = parse_ts(w["updated_at"]), parse_ts(w["payment_date"])
    w["payment_date"] = to_date(pdate)
    w["amount"] = w["amount"].map(parse_amount)
    rej.add(~pid_ok, "invalid_payment_id")
    rej.add(w["account_id"].isna(), "missing_account_id")
    rej.add(w["updated_at"].isna(), "invalid_updated_at")
    rej.add(pdate.isna(), "invalid_payment_date")
    rej.add(pd.Series([is_missing(a) for a in w["amount"]], index=w.index), "invalid_amount")
    rej.add(pd.Series([(not is_missing(a)) and a <= 0 for a in w["amount"]], index=w.index), "non_positive_amount")
    benef_missing = blank_to_none(w["beneficiary_name"]).isna()
    w["beneficiary_name"] = norm_str(w["beneficiary_name"], default="UNKNOWN")
    w["beneficiary_account"] = blank_to_none(w["beneficiary_account"])
    w["currency"] = norm_str(w["currency"], upper=True, default="ZAR")
    w["payment_method"] = map_enum(w["payment_method"], PAY_METHOD, "OTHER")
    w["status"] = map_enum(w["status"], PAY_STATUS, "UNKNOWN")
    return finish(raw, w, rej, "payment_id", cols, {"beneficiary_defaulted_unknown": int(benef_missing.sum())})


# --------------------------------------------------------------------------- loans
LOAN_STATUS = {"active": "ACTIVE", "settled": "SETTLED", "arrears": "ARREARS", "written_off": "WRITTEN_OFF"}
LOAN_TYPE = {"home": "HOME", "vehicle": "VEHICLE", "personal": "PERSONAL"}


def clean_loans(raw: pd.DataFrame) -> CleanResult:
    cols = ["loan_id", "customer_id", "account_id", "loan_type", "principal", "outstanding_balance",
            "terms_interest_rate_pct", "terms_term_months", "status", "originated_on", "updated_at"]
    raw = ensure_cols(raw, cols + ["_batch_id"])
    w, rej = raw.copy(), Rejects()
    w["loan_id"], lid_ok = _id_ok(w["loan_id"], r"^L\d{7}$")
    w["customer_id"], cust_ok = _id_ok(w["customer_id"], r"^C\d{6}$")
    w["account_id"] = norm_str(w["account_id"], upper=True)
    w["updated_at"] = parse_ts(w["updated_at"])
    w["principal"], w["outstanding_balance"] = w["principal"].map(parse_amount), w["outstanding_balance"].map(parse_amount)
    rej.add(~lid_ok, "invalid_loan_id")
    rej.add(~cust_ok, "invalid_customer_id")
    rej.add(w["updated_at"].isna(), "invalid_updated_at")
    rej.add(pd.Series([is_missing(p) or p <= 0 for p in w["principal"]], index=w.index), "invalid_principal")
    rej.add(pd.Series([is_missing(o) or o < 0 for o in w["outstanding_balance"]], index=w.index),
            "invalid_outstanding_balance")
    w["loan_type"] = map_enum(w["loan_type"], LOAN_TYPE, "OTHER")
    w["status"] = map_enum(w["status"], LOAN_STATUS, "UNKNOWN")
    rate = pd.to_numeric(w["terms_interest_rate_pct"], errors="coerce")
    w["interest_rate_pct"] = rate.where((rate >= 0) & (rate <= 100))
    term = pd.to_numeric(w["terms_term_months"], errors="coerce")
    w["term_months"] = term.where(term > 0).astype("Int64")
    w["originated_on"] = to_date(parse_ts(w["originated_on"]))
    out = ["loan_id", "customer_id", "account_id", "loan_type", "principal", "outstanding_balance",
           "interest_rate_pct", "term_months", "status", "originated_on", "updated_at"]
    return finish(raw, w, rej, "loan_id", out)


CLEANERS = {"customers": clean_customers, "accounts": clean_accounts, "transactions": clean_transactions,
            "payments": clean_payments, "loans": clean_loans}


# --------------------------------------------------------------------------- referential integrity
def split_orphans(df: pd.DataFrame, fk_col: str, valid_keys: set, reason: str, *, nullable: bool = False
                  ) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Rows whose foreign key is not in `valid_keys` are quarantined, not loaded."""
    if df.empty:
        return df.drop(columns=["_raw_json"], errors="ignore"), pd.DataFrame(columns=["reason", "record_json", "_batch_id"])
    present = df[fk_col].notna()
    bad = (~df[fk_col].isin(valid_keys)) & (present if nullable else True)
    orphans = df[bad]
    rejected = pd.DataFrame({"reason": reason, "record_json": orphans["_raw_json"].to_numpy(),
                             "_batch_id": orphans["_batch_id"].to_numpy()})
    return df[~bad].drop(columns=["_raw_json"]).reset_index(drop=True), rejected
