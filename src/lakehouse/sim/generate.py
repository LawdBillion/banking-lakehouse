"""Simulated banking source systems.

!!! ALL DATA PRODUCED HERE IS SYNTHETIC !!!
Names, emails (example.com), phone numbers, balances and transactions are randomly
generated from a seeded RNG. Nothing is real customer data. The generator deliberately
injects realistic data-quality problems (mixed date formats, duplicate rows, casing,
missing values, orphan keys, currency-formatted strings) so the cleaning layer has real
work to do.

Source systems created under DATA_DIR/source:
  * Customer API + Transaction API -> api_store.db   (served by lakehouse.sim.mock_api)
  * Account Database               -> core_banking.db (relational source)
  * Payment Processing             -> payments/payments_YYYYMMDD.csv
  * Loan Management                -> loans/loans_batch_NNN.json
"""

from __future__ import annotations

import csv
import json
import random
import shutil
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

from sqlalchemy import create_engine, text

from lakehouse.config import Settings

UTC = UTC
DAY1_AS_OF = datetime(2026, 11, 1, 20, 0, 0, tzinfo=UTC)

FIRST = ["Thabo", "Lerato", "Sipho", "Naledi", "Johan", "Aisha", "Pieter", "Zanele", "Kagiso", "Nomsa",
         "Mandla", "Fatima", "Riaan", "Palesa", "Bongani", "Charlene", "Tshepo", "Ayanda", "Willem", "Lindiwe",
         "Themba", "Refilwe", "Dineo", "Kabelo", "Ruan", "Thandi", "Sello", "Megan", "Yusuf", "Busisiwe"]
LAST = ["Mokoena", "Naidoo", "Van der Merwe", "Dlamini", "Botha", "Khumalo", "Pillay", "Nkosi", "Smit",
        "Mahlangu", "Molefe", "Govender", "Joubert", "Sithole", "Ndlovu", "Mthembu", "Du Plessis", "Zulu",
        "Maseko", "Kruger", "Mabasa", "Chetty", "Radebe", "Venter", "Tau"]
PROVINCES = ["Gauteng", "Western Cape", "KwaZulu-Natal", "Eastern Cape", "Limpopo", "Mpumalanga",
             "North West", "Free State", "Northern Cape"]
PROVINCE_W = [35, 15, 18, 8, 6, 5, 5, 5, 3]
PROVINCE_VARIANTS = {"Gauteng": ["GP", "gauteng", "Gauteng "], "Western Cape": ["WC", "western cape"],
                     "KwaZulu-Natal": ["KZN", "kwazulu natal"], "Eastern Cape": ["EC"],
                     "Limpopo": ["LP"], "Mpumalanga": ["MP"], "North West": ["NW", "north-west"],
                     "Free State": ["FS"], "Northern Cape": ["NC"]}
MERCHANTS = ["Pick n Pay", "Checkers", "Woolworths", "Shoprite", "Engen", "Shell", "Uber", "Takealot",
             "Dis-Chem", "Clicks", "Mr Price", "Builders Warehouse", "Vida e Caffè", "Nando's", "Netflix"]
BENEFICIARIES = ["City Power", "Telkom", "Vodacom", "Discovery Health", "Rent - Property Manager", "SARS",
                 "Old Mutual", "Municipal Rates", "DSTV", "School Fees", "Insurance Premium"]

CUSTOMER_COLS = ["customer_id", "first_name", "last_name", "email", "phone", "date_of_birth", "province",
                 "segment", "kyc_status", "created_at", "updated_at"]
PAYMENT_COLS = ["payment_id", "account_id", "beneficiary_name", "beneficiary_account", "amount", "currency",
                "payment_method", "status", "payment_date", "updated_at"]


def iso_z(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _rand_dt(rng: random.Random, start: datetime, end: datetime) -> datetime:
    if end <= start:
        return start
    return start + timedelta(seconds=rng.randint(0, int((end - start).total_seconds())))


# --------------------------------------------------------------------------- dirty-value helpers
def _phone(rng: random.Random) -> str:
    return "0" + rng.choice(["60", "61", "71", "72", "73", "74", "76", "78", "79", "81", "82", "83", "84"]) \
        + "555" + f"{rng.randint(0, 9999):04d}"


def _phone_variant(local: str, rng: random.Random) -> str | None:
    r = rng.random()
    if r < 0.04:
        return None
    if r < 0.05:
        return "12345"  # invalid
    style = rng.choice(["local", "intl_spaces", "intl", "dashes"])
    if style == "local":
        return local
    if style == "intl_spaces":
        return f"+27 {local[1:3]} {local[3:6]} {local[6:]}"
    if style == "intl":
        return "27" + local[1:]
    return f"{local[:3]}-{local[3:6]}-{local[6:]}"


def _case_variant(value: str, rng: random.Random) -> str:
    r = rng.random()
    if r < 0.03:
        return value.upper()
    if r < 0.06:
        return value.lower()
    if r < 0.09:
        return f"  {value} "
    return value


def _dirty_amount(amount: float, rng: random.Random):
    r = rng.random()
    if r < 0.03:
        return f"{amount:.2f}"
    if r < 0.05:
        return f"R {amount:,.2f}"
    if r < 0.052:
        return rng.choice([None, "N/A", "abc"])
    return amount


def _dirty_type(is_debit: bool, rng: random.Random):
    if rng.random() < 0.001:
        return None
    return rng.choice(["DEBIT", "debit", "DR", "D"] if is_debit else ["CREDIT", "credit", "CR", "C"])


def _dirty_ts(dt: datetime, rng: random.Random) -> str:
    r = rng.random()
    if r < 0.70:
        return iso_z(dt)
    if r < 0.85:
        return dt.strftime("%Y-%m-%d %H:%M:%S")  # naive -> treated as UTC by convention
    if r < 0.95:
        return (dt + timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%S+02:00")
    return dt.strftime("%d/%m/%Y %H:%M")


# --------------------------------------------------------------------------- schema DDL
API_DDL = """
CREATE TABLE customers (customer_id TEXT, first_name TEXT, last_name TEXT, email TEXT, phone TEXT,
    date_of_birth TEXT, province TEXT, segment TEXT, kyc_status TEXT, created_at TEXT, updated_at TEXT);
CREATE INDEX ix_customers_updated ON customers(updated_at);
CREATE INDEX ix_customers_id ON customers(customer_id);
CREATE TABLE transactions (transaction_id TEXT, account_id TEXT, txn_ts TEXT, amount, txn_type TEXT,
    channel TEXT, merchant TEXT, currency TEXT, status TEXT, updated_at TEXT);
CREATE INDEX ix_txn_updated ON transactions(updated_at);
CREATE INDEX ix_txn_id ON transactions(transaction_id);
"""

CORE_DDL = [
    """CREATE TABLE accounts (account_id TEXT PRIMARY KEY, customer_id TEXT NOT NULL, account_type TEXT,
        currency TEXT, balance NUMERIC(18,2), status TEXT, opened_at TEXT, updated_at TEXT NOT NULL)""",
    "CREATE INDEX ix_accounts_updated ON accounts(updated_at)",
]


def _meta_path(settings: Settings) -> Path:
    return settings.source_dir / "_sim_meta.json"


def _write_payments_file(path: Path, rows: list[list]) -> None:
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(PAYMENT_COLS)
        w.writerows(rows)


def _payment_date_variant(d: datetime, rng: random.Random) -> str:
    r = rng.random()
    if r < 0.60:
        return d.strftime("%Y-%m-%d")
    if r < 0.85:
        return d.strftime("%d/%m/%Y")
    return f"{d.day} {d.strftime('%b %Y')}"


def _payment_row(pid: int, account_id: str, day: datetime, rng: random.Random, *, dirty: bool = True,
                 status: str | None = None, updated_at: datetime | None = None) -> list:
    amount = round(rng.lognormvariate(6.0, 0.8), 2)
    amt_out: object = amount
    if dirty and rng.random() < 0.10:
        amt_out = f"R {amount:,.2f}"
    benef = rng.choice(BENEFICIARIES)
    if dirty and rng.random() < 0.04:
        benef = ""
    st = status or rng.choices(["COMPLETED", "PENDING", "FAILED"], [90, 6, 4])[0]
    if dirty:
        st = rng.choice([st, st.lower(), st.title()])
    method = rng.choice(["EFT", "DEBIT_ORDER", "RTC", "PAYSHAP"])
    if dirty:
        method = rng.choice([method, method.lower(), method.replace("_", " ")])
    return [f"P{pid:08d}", account_id, benef, f"62{rng.randint(10**8, 10**9 - 1)}", amt_out, "ZAR", method, st,
            _payment_date_variant(day, rng) if dirty else day.strftime("%Y-%m-%d"),
            iso_z(updated_at or day.replace(hour=18))]


def _loan_record(lid: int, customer_id: str, account_id: str | None, rng: random.Random, as_of: datetime,
                 *, dirty: bool = True) -> dict:
    principal = round(rng.choice([25000, 60000, 150000, 320000, 650000, 1200000]) * rng.uniform(0.8, 1.2), 2)
    originated = _rand_dt(rng, datetime(2019, 1, 1, tzinfo=UTC), as_of - timedelta(days=60))
    status = rng.choices(["ACTIVE", "SETTLED", "ARREARS"], [85, 8, 7])[0]
    if dirty:
        status = rng.choice([status, status.lower(), status.title() + " "])
    return {
        "loan_id": f"L{lid:07d}", "customer_id": customer_id, "account_id": account_id,
        "loan_type": rng.choice(["HOME", "VEHICLE", "PERSONAL"]),
        "principal": -abs(principal) if dirty and rng.random() < 0.005 else principal,
        "outstanding_balance": round(principal * rng.uniform(0.2, 0.98), 2),
        "status": status,
        "originated_on": originated.strftime("%Y-%m-%d") if not dirty or rng.random() < 0.85
        else originated.strftime("%d/%m/%Y"),
        "updated_at": iso_z(_rand_dt(rng, originated, as_of)),
        "terms": {"interest_rate_pct": round(rng.uniform(8.5, 18.5), 2),
                  "term_months": rng.choice([12, 24, 36, 48, 60, 72, 84])},
    }


# --------------------------------------------------------------------------- initial generation
def generate_sources(settings: Settings, n_customers: int = 1000, seed: int = 42,
                     as_of: datetime = DAY1_AS_OF) -> dict:
    """Create all five simulated source systems (day 1). Returns a summary dict."""
    rng = random.Random(seed)
    src = settings.source_dir
    if src.exists():
        shutil.rmtree(src)
    settings.payments_dir.mkdir(parents=True)
    settings.loans_dir.mkdir(parents=True)

    # ---------------- customers
    customers: list[dict] = []
    for i in range(1, n_customers + 1):
        first, last = rng.choice(FIRST), rng.choice(LAST)
        province = rng.choices(PROVINCES, PROVINCE_W)[0]
        created = _rand_dt(rng, datetime(2019, 1, 1, tzinfo=UTC), datetime(2026, 6, 30, tzinfo=UTC))
        updated = _rand_dt(rng, created, as_of)
        dob = _rand_dt(rng, datetime(1950, 1, 1, tzinfo=UTC), datetime(2005, 12, 31, tzinfo=UTC))
        email = f"{first.lower()}.{last.lower().replace(' ', '')}{i}@example.com"
        r = rng.random()
        email_out = None if r < 0.03 else "not-an-email" if r < 0.045 else \
            (email.upper() if r < 0.075 else f" {email} " if r < 0.09 else email)
        prov_out = None if rng.random() < 0.06 else (
            rng.choice(PROVINCE_VARIANTS[province]) if rng.random() < 0.12 else province)
        seg = rng.choices(["RETAIL", "PREMIUM", "BUSINESS"], [75, 18, 7])[0]
        kyc = rng.choices(["VERIFIED", "PENDING", "EXPIRED"], [90, 7, 3])[0]
        customers.append({
            "customer_id": f"C{i:06d}", "first_name": _case_variant(first, rng), "last_name": _case_variant(last, rng),
            "email": email_out, "phone": _phone_variant(_phone(rng), rng),
            "date_of_birth": None if rng.random() < 0.01 else (
                dob.strftime("%Y-%m-%d") if rng.random() < 0.85 else dob.strftime("%d/%m/%Y")),
            "province": prov_out, "segment": None if rng.random() < 0.05 else rng.choice([seg, seg.title(), seg.lower()]),
            "kyc_status": rng.choice([kyc, kyc.lower()]), "created_at": iso_z(created), "updated_at": iso_z(updated),
        })
    # stale duplicate versions of ~0.5% of customers (older updated_at, different phone)
    stale = []
    for c in rng.sample(customers, max(1, n_customers // 200)):
        old = dict(c)
        old["phone"] = _phone(rng)
        old["updated_at"] = iso_z(datetime.strptime(c["created_at"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC))
        stale.append(old)

    # ---------------- accounts + transactions
    accounts: list[dict] = []
    txn_rows: list[tuple] = []  # (dt, account_id, is_debit, amount, channel, merchant, status)
    aid = 0
    for c in customers:
        created = datetime.strptime(c["created_at"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)
        for _ in range(rng.choices([1, 2, 3], [55, 35, 10])[0]):
            aid += 1
            account_id = f"A{aid:07d}"
            a_type = rng.choices(["CHEQUE", "SAVINGS", "CREDIT_CARD"], [50, 35, 15])[0]
            status = rng.choices(["ACTIVE", "DORMANT", "CLOSED", "FROZEN"], [92, 4, 3, 1])[0]
            opened = _rand_dt(rng, created, created + timedelta(days=60))
            end = as_of if status == "ACTIVE" else as_of - timedelta(days=60)
            start = max(opened, as_of - timedelta(days=300))
            net = 0.0
            for _ in range(rng.randint(15, 70) if end > start else 0):
                dt = _rand_dt(rng, start, end)
                is_debit = rng.random() < 0.82
                amount = min(round(rng.lognormvariate(5.2, 0.9), 2), 25000.0) if is_debit \
                    else round(rng.lognormvariate(8.8, 0.6), 2)
                channel = rng.choices(["POS", "ONLINE", "ATM", "EFT", "BRANCH"], [45, 25, 10, 15, 5])[0] if is_debit \
                    else rng.choice(["EFT", "EFT", "BRANCH", "ATM"])
                merchant = rng.choice(MERCHANTS) if channel in ("POS", "ONLINE") else (
                    "CASH WITHDRAWAL" if channel == "ATM" and is_debit else "EFT TRANSFER")
                recent = dt > as_of - timedelta(days=2)
                st = (rng.choices(["POSTED", "PENDING"], [80, 20])[0] if recent
                      else rng.choices(["POSTED", "REVERSED"], [98.5, 1.5])[0])
                if st == "POSTED":
                    net += -amount if is_debit else amount
                txn_rows.append((dt, account_id, is_debit, amount, channel, merchant, st))
            accounts.append({
                "account_id": account_id, "customer_id": c["customer_id"],
                "account_type": rng.choice([a_type, a_type.lower(), a_type.title().replace("_", " ")]),
                "currency": None if rng.random() < 0.02 else "ZAR",
                "balance": None if rng.random() < 0.01 else round(rng.uniform(0, 20000) + net, 2),
                "status": rng.choice([status, status.lower()]), "opened_at": iso_z(opened),
                "updated_at": iso_z(_rand_dt(rng, max(opened, as_of - timedelta(days=30)), as_of)),
            })
    txn_rows.sort(key=lambda r: r[0])
    api_txns, bad_amount = [], 0
    for n, (dt, account_id, is_debit, amount, channel, merchant, st) in enumerate(txn_rows, start=1):
        amt_out = _dirty_amount(amount, rng)
        if amt_out is None or amt_out in ("N/A", "abc"):
            bad_amount += 1
        row = (f"T{n:08d}", account_id, _dirty_ts(dt, rng), amt_out, _dirty_type(is_debit, rng), channel,
               None if rng.random() < 0.08 else merchant, None if rng.random() < 0.02 else "ZAR", st, iso_z(dt))
        api_txns.append(row)
        if rng.random() < 0.01:  # duplicate delivery of the same transaction
            api_txns.append(row)
    n_txn = len(txn_rows)
    orphan_n = max(1, n_txn // 1000)
    for k in range(orphan_n):
        n_txn += 1
        dt = _rand_dt(rng, as_of - timedelta(days=30), as_of)
        api_txns.append((f"T{n_txn:08d}", "A9999999", iso_z(dt), 99.99, "DEBIT", "POS", "UNKNOWN MERCHANT", "ZAR",
                         "POSTED", iso_z(dt)))

    # ---------------- write API store + core DB
    with sqlite3.connect(settings.api_store_path) as con:
        con.executescript(API_DDL)
        con.executemany(f"INSERT INTO customers VALUES ({','.join('?' * len(CUSTOMER_COLS))})",
                        [tuple(c[k] for k in CUSTOMER_COLS) for c in customers + stale])
        con.executemany("INSERT INTO transactions VALUES (?,?,?,?,?,?,?,?,?,?)", api_txns)
    engine = create_engine(settings.core_db_url)
    with engine.begin() as conn:
        for ddl in CORE_DDL:
            conn.execute(text(ddl))
        conn.execute(text("INSERT INTO accounts VALUES (:account_id,:customer_id,:account_type,:currency,:balance,"
                          ":status,:opened_at,:updated_at)"), accounts)
    engine.dispose()

    # ---------------- payments CSV (30 daily files)
    pid = 0
    per_day = max(5, (3 * n_customers) // 30)
    live_accounts = [a["account_id"] for a in accounts]
    for d in range(29, -1, -1):
        day = (as_of - timedelta(days=d)).replace(hour=0, minute=0, second=0)
        rows = []
        for _ in range(per_day):
            pid += 1
            acct = "A9999998" if rng.random() < 0.003 else rng.choice(live_accounts)
            row = _payment_row(pid, acct, day, rng)
            rows.append(row)
            if rng.random() < 0.01:
                rows.append(list(row))  # duplicate row inside the file
        _write_payments_file(settings.payments_dir / f"payments_{day:%Y%m%d}.csv", rows)

    # ---------------- loans JSON
    loans, lid = [], 0
    by_customer: dict[str, list[str]] = {}
    for a in accounts:
        by_customer.setdefault(a["customer_id"], []).append(a["account_id"])
    for c in rng.sample(customers, n_customers // 4):
        lid += 1
        acct = rng.choice(by_customer[c["customer_id"]]) if rng.random() < 0.8 else None
        loans.append(_loan_record(lid, c["customer_id"], acct, rng, as_of))
    (settings.loans_dir / "loans_batch_001.json").write_text(
        json.dumps({"source_system": "LMS", "extracted_at": iso_z(as_of), "records": loans}, indent=1),
        encoding="utf-8")

    meta = {"day": 1, "next_customer": n_customers + 1, "next_account": aid + 1, "next_txn": n_txn + 1,
            "next_payment": pid + 1, "next_loan": lid + 1, "seed": seed, "batch": 1}
    _meta_path(settings).write_text(json.dumps(meta), encoding="utf-8")
    return {"customers": len(customers), "customer_stale_duplicates": len(stale), "accounts": len(accounts),
            "transactions_rows": len(api_txns), "transactions_orphan_injected": orphan_n,
            "payments_rows": pid, "payment_files": 30, "loans": len(loans), "as_of": iso_z(as_of)}


# --------------------------------------------------------------------------- day-N changes
def advance_day(settings: Settings) -> dict:
    """Apply one more day of source-system activity: new rows, updates, no-op touches and a
    few deliberately bad rows. Returns exact counts so tests can assert on them."""
    meta = json.loads(_meta_path(settings).read_text(encoding="utf-8"))
    meta["day"] += 1
    meta["batch"] += 1
    rng = random.Random(meta["seed"] * 1000 + meta["day"])
    as_of = DAY1_AS_OF + timedelta(days=meta["day"] - 1)
    day_start = as_of.replace(hour=0, minute=0, second=0)
    out: dict = {"day": meta["day"], "as_of": iso_z(as_of)}

    con = sqlite3.connect(settings.api_store_path)
    engine = create_engine(settings.core_db_url)

    # --- customers: updates, no-op touches, new
    ids = [r[0] for r in con.execute("SELECT DISTINCT customer_id FROM customers ORDER BY customer_id")]
    picked = rng.sample(ids, max(3, len(ids) * 5 // 100))
    n_upd, n_touch = max(2, len(picked) - max(1, len(ids) // 100)), 0
    latest = "updated_at = (SELECT MAX(c2.updated_at) FROM customers c2 WHERE c2.customer_id = customers.customer_id)"
    for k, cid in enumerate(picked):
        ts = iso_z(_rand_dt(rng, day_start, as_of))
        if k >= n_upd:  # source "touches" the row without changing business values
            con.execute(f"UPDATE customers SET updated_at=? WHERE customer_id=? AND {latest}", (ts, cid))
            n_touch += 1
            continue
        field = ["email", "phone", "province", "kyc_status"][k % 4]
        if field == "email":
            con.execute(f"UPDATE customers SET email=?, updated_at=? WHERE customer_id=? AND {latest}",
                        (f"updated.{cid.lower()}.d{meta['day']}@example.com", ts, cid))
        elif field == "phone":
            con.execute(f"UPDATE customers SET phone=?, updated_at=? WHERE customer_id=? AND {latest}",
                        (_phone(rng), ts, cid))
        elif field == "province":
            cur = con.execute(f"SELECT province FROM customers WHERE customer_id=? AND {latest}", (cid,)).fetchone()[0]
            cur_norm = (cur or "").strip().lower()
            new = next(p for p in PROVINCES if p.lower() != cur_norm and p not in PROVINCE_VARIANTS.get(cur or "", []))
            con.execute(f"UPDATE customers SET province=?, updated_at=? WHERE customer_id=? AND {latest}",
                        (new, ts, cid))
        else:
            cur = con.execute(f"SELECT kyc_status FROM customers WHERE customer_id=? AND {latest}", (cid,)).fetchone()[0]
            new = "PENDING" if (cur or "").strip().upper() == "VERIFIED" else "VERIFIED"
            con.execute(f"UPDATE customers SET kyc_status=?, updated_at=? WHERE customer_id=? AND {latest}",
                        (new, ts, cid))
    out["customers_updated"], out["customers_noop_touched"] = n_upd, n_touch

    new_customers, new_accounts = [], []
    for _ in range(max(3, len(ids) * 3 // 100)):
        i = meta["next_customer"]; meta["next_customer"] += 1
        first, last = rng.choice(FIRST), rng.choice(LAST)
        ts = _rand_dt(rng, day_start, as_of)
        new_customers.append((f"C{i:06d}", first, last, f"{first.lower()}.{last.lower().replace(' ', '')}{i}@example.com",
                              _phone(rng), "1990-04-15", rng.choices(PROVINCES, PROVINCE_W)[0], "RETAIL", "PENDING",
                              iso_z(ts), iso_z(ts)))
        for _ in range(rng.choice([1, 2])):
            a = meta["next_account"]; meta["next_account"] += 1
            new_accounts.append({"account_id": f"A{a:07d}", "customer_id": f"C{i:06d}", "account_type": "CHEQUE",
                                 "currency": "ZAR", "balance": 0.0, "status": "ACTIVE", "opened_at": iso_z(ts),
                                 "updated_at": iso_z(ts)})
    con.executemany(f"INSERT INTO customers VALUES ({','.join('?' * len(CUSTOMER_COLS))})", new_customers)
    out["customers_new"] = len(new_customers)

    # --- transactions: new on existing + new accounts, pending -> posted, bad rows
    with engine.begin() as conn:
        existing = conn.execute(text(
            "SELECT account_id, balance FROM accounts WHERE LOWER(TRIM(status))='active'")).fetchall()
    chosen = rng.sample(existing, max(5, len(existing) * 12 // 100))
    balance_delta: dict[str, float] = {}
    new_txn_rows = []

    def add_txn(account_id: str, balance_tracked: bool = True) -> None:
        n = meta["next_txn"]; meta["next_txn"] += 1
        is_debit = rng.random() < 0.8
        amount = round(rng.lognormvariate(5.2, 0.7), 2)
        ts = _rand_dt(rng, day_start, as_of)
        new_txn_rows.append((f"T{n:08d}", account_id, iso_z(ts), amount, "DEBIT" if is_debit else "CREDIT",
                             rng.choice(["POS", "ONLINE", "EFT"]), rng.choice(MERCHANTS), "ZAR", "POSTED", iso_z(ts)))
        if balance_tracked:
            balance_delta[account_id] = balance_delta.get(account_id, 0.0) + (-amount if is_debit else amount)

    for acct_id, _bal in chosen:
        for _ in range(rng.randint(1, 4)):
            add_txn(acct_id)
    for a in new_accounts:
        for _ in range(rng.randint(1, 3)):
            add_txn(a["account_id"])
    good_new = len(new_txn_rows)
    # bad rows (counted so tests can assert they were quarantined)
    for amt in ("N/A", None):
        n = meta["next_txn"]; meta["next_txn"] += 1
        ts = iso_z(_rand_dt(rng, day_start, as_of))
        new_txn_rows.append((f"T{n:08d}", chosen[0][0], ts, amt, "DEBIT", "POS", "BAD AMOUNT TEST", "ZAR", "POSTED", ts))
    n = meta["next_txn"]; meta["next_txn"] += 1
    ts = iso_z(_rand_dt(rng, day_start, as_of))
    new_txn_rows.append((f"T{n:08d}", "A9999999", ts, 10.0, "DEBIT", "POS", "ORPHAN TEST", "ZAR", "POSTED", ts))
    con.executemany("INSERT INTO transactions VALUES (?,?,?,?,?,?,?,?,?,?)", new_txn_rows)

    pending = con.execute("SELECT DISTINCT transaction_id, account_id, amount, txn_type FROM transactions "
                          "WHERE status='PENDING'").fetchall()
    ts = iso_z(as_of - timedelta(hours=1))
    n_posted = 0
    for tid, acct, amount, ttype in pending:
        con.execute("UPDATE transactions SET status='POSTED', updated_at=? WHERE transaction_id=?", (ts, tid))
        n_posted += 1
        try:
            val = float(amount)
            is_debit = str(ttype or "").strip().upper() in ("DEBIT", "DR", "D")
            balance_delta[acct] = balance_delta.get(acct, 0.0) + (-val if is_debit else val)
        except (TypeError, ValueError):
            pass
    out.update({"transactions_new": good_new, "transactions_updated": n_posted,
                "transactions_bad_injected": {"invalid_amount": 2, "orphan_account": 1}})

    # --- accounts: balance updates + new
    upd_ts = iso_z(as_of - timedelta(minutes=30))
    n_acc_upd = 0
    with engine.begin() as conn:
        for acct, delta in balance_delta.items():
            if acct in {a["account_id"] for a in new_accounts}:
                continue
            res = conn.execute(text("UPDATE accounts SET balance = COALESCE(balance, 0) + :d, updated_at = :ts "
                                    "WHERE account_id = :a"), {"d": round(delta, 2), "ts": upd_ts, "a": acct})
            n_acc_upd += res.rowcount
        for a in new_accounts:
            a["balance"] = round(balance_delta.get(a["account_id"], 0.0), 2)
        conn.execute(text("INSERT INTO accounts VALUES (:account_id,:customer_id,:account_type,:currency,:balance,"
                          ":status,:opened_at,:updated_at)"), new_accounts)
    out.update({"accounts_new": len(new_accounts), "accounts_updated": n_acc_upd})
    con.commit(); con.close(); engine.dispose()

    # --- payments: new file with new rows + status updates to earlier PENDING payments
    prior_pending: dict[str, list] = {}
    for f in sorted(settings.payments_dir.glob("payments_*.csv")):
        with f.open(newline="", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                if row["status"].strip().upper() == "PENDING":
                    prior_pending[row["payment_id"]] = row
                else:
                    prior_pending.pop(row["payment_id"], None)
    rows = []
    for pid_str, row in list(prior_pending.items())[:8]:
        upd = [row[c] for c in PAYMENT_COLS]
        upd[PAYMENT_COLS.index("status")] = "COMPLETED"
        upd[PAYMENT_COLS.index("updated_at")] = iso_z(as_of - timedelta(hours=2))
        rows.append(upd)
    n_pay_upd = len(rows)
    live = [r[0] for r in existing]
    for _ in range(40):
        p = meta["next_payment"]; meta["next_payment"] += 1
        rows.append(_payment_row(p, rng.choice(live), day_start, rng, dirty=False, status="COMPLETED",
                                 updated_at=_rand_dt(rng, day_start, as_of)))
    _write_payments_file(settings.payments_dir / f"payments_{day_start:%Y%m%d}.csv", rows)
    out.update({"payments_new": 40, "payments_updated": n_pay_upd})

    # --- loans: new batch with updates (balance paid down) + new loans
    latest_loans: dict[str, dict] = {}
    for f in sorted(settings.loans_dir.glob("loans_batch_*.json")):
        for rec in json.loads(f.read_text(encoding="utf-8"))["records"]:
            latest_loans[rec["loan_id"]] = rec
    candidates = [r for r in latest_loans.values()
                  if r["status"].strip().upper() == "ACTIVE" and r["principal"] > 0 and r["outstanding_balance"] > 2000]
    recs, n_loan_upd = [], 0
    for rec in rng.sample(candidates, min(10, len(candidates))):
        new = dict(rec)
        new["outstanding_balance"] = round(rec["outstanding_balance"] - rng.uniform(500, 1500), 2)
        new["updated_at"] = iso_z(_rand_dt(rng, day_start, as_of))
        recs.append(new); n_loan_upd += 1
    n_loan_new = 0
    for cid in rng.sample(ids, 5):
        l = meta["next_loan"]; meta["next_loan"] += 1
        rec = _loan_record(l, cid, None, rng, as_of, dirty=False)
        rec["status"], rec["principal"] = "ACTIVE", abs(rec["principal"])
        rec["updated_at"] = iso_z(_rand_dt(rng, day_start, as_of))
        recs.append(rec); n_loan_new += 1
    (settings.loans_dir / f"loans_batch_{meta['batch']:03d}.json").write_text(
        json.dumps({"source_system": "LMS", "extracted_at": iso_z(as_of), "records": recs}, indent=1), encoding="utf-8")
    out.update({"loans_new": n_loan_new, "loans_updated": n_loan_upd})

    _meta_path(settings).write_text(json.dumps(meta), encoding="utf-8")
    return out
