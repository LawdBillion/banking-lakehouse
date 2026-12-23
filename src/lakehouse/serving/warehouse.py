"""Serving layer: curated Delta tables -> relational database (PostgreSQL in Docker, SQLite locally).

Tables are generated from the same TableSpec contracts as the lakehouse, so the serving schema can
never drift from the curated layer. Loads are incremental (per-table `_lake_updated_at` watermark)
and idempotent (INSERT .. ON CONFLICT DO UPDATE on the primary key).

Also holds the operational tables: users (auth), pipeline_runs, api_audit_log.
"""

from __future__ import annotations

import hashlib
import hmac
import logging
import secrets
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pandas as pd
import pyarrow as pa
from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    Date,
    DateTime,
    Float,
    Index,
    Integer,
    MetaData,
    Numeric,
    String,
    Table,
    Text,
    create_engine,
    func,
    select,
    text,
)
from sqlalchemy.engine import Engine

from lakehouse.ingestion.state import StateStore
from lakehouse.transform.delta_store import DeltaStore
from lakehouse.transform.schemas import GOLD, SILVER, TableSpec

log = logging.getLogger(__name__)
metadata = MetaData()

SERVED_SPECS: dict[str, TableSpec] = {
    "customers": SILVER["customers"], "accounts": SILVER["accounts"], "transactions": SILVER["transactions"],
    "payments": SILVER["payments"], "loans": SILVER["loans"], "customer_360": GOLD["customer_360"],
    "account_summary": GOLD["account_summary"], "daily_transactions": GOLD["daily_transactions"],
}
EXTRA_INDEXES = {
    "accounts": ["customer_id"], "transactions": ["account_id", "txn_ts"], "payments": ["account_id"],
    "loans": ["customer_id"], "account_summary": ["customer_id"],
}


def _sa_type(t: pa.DataType):
    if pa.types.is_string(t):
        return String
    if pa.types.is_date(t):
        return Date
    if pa.types.is_timestamp(t):
        return DateTime(timezone=True)
    if pa.types.is_decimal(t):
        return Numeric(18, 2, asdecimal=True)
    if pa.types.is_int64(t):
        return BigInteger
    if pa.types.is_int32(t):
        return Integer
    if pa.types.is_floating(t):
        return Float
    raise TypeError(f"unsupported arrow type {t}")


def _build_tables() -> dict[str, Table]:
    tables: dict[str, Table] = {}
    for name, spec in SERVED_SPECS.items():
        cols = [Column(f.name, _sa_type(f.type), primary_key=f.name in spec.key,
                       autoincrement=False if f.name in spec.key else None) for f in spec.fields]
        cols.append(Column("lake_updated_at", DateTime(timezone=True), nullable=False))
        t = Table(name, metadata, *cols)
        for c in EXTRA_INDEXES.get(name, []):
            Index(f"ix_{name}_{c}", t.c[c])
        tables[name] = t
    return tables


TABLES = _build_tables()

users_table = Table("users", metadata,
                    Column("username", String(64), primary_key=True), Column("password_hash", String(256), nullable=False),
                    Column("role", String(32), nullable=False), Column("disabled", Boolean, nullable=False, default=False))
runs_table = Table("pipeline_runs", metadata,
                   Column("run_id", String(40), primary_key=True), Column("started_at", DateTime(timezone=True)),
                   Column("finished_at", DateTime(timezone=True)), Column("status", String(16)),
                   Column("mode", String(16)), Column("summary_json", Text))
audit_table = Table("api_audit_log", metadata,
                    Column("id", Integer, primary_key=True, autoincrement=True),
                    Column("ts", DateTime(timezone=True), nullable=False), Column("username", String(64)),
                    Column("role", String(32)), Column("method", String(8)), Column("path", String(256)),
                    Column("status_code", Integer), Column("pii_unmasked", Boolean), Column("rows_returned", Integer))


def make_engine(url: str) -> Engine:
    kwargs: dict = {"future": True}
    if url.startswith("sqlite"):
        kwargs["connect_args"] = {"check_same_thread": False}
        path = url.split("sqlite:///", 1)[-1]
        if path and path != ":memory:":  # a fresh checkout has no data/ directory yet
            Path(path).parent.mkdir(parents=True, exist_ok=True)
    else:
        kwargs["pool_pre_ping"] = True
    return create_engine(url, **kwargs)


def init_schema(engine: Engine) -> None:
    metadata.create_all(engine)


# --------------------------------------------------------------------------- password hashing (stdlib scrypt)
def hash_password(password: str, *, salt: bytes | None = None) -> str:
    salt = salt or secrets.token_bytes(16)
    dk = hashlib.scrypt(password.encode(), salt=salt, n=2 ** 14, r=8, p=1, dklen=32)
    return f"scrypt${salt.hex()}${dk.hex()}"


def verify_password(password: str, stored: str) -> bool:
    try:
        scheme, salt_hex, dk_hex = stored.split("$")
        if scheme != "scrypt":
            return False
        dk = hashlib.scrypt(password.encode(), salt=bytes.fromhex(salt_hex), n=2 ** 14, r=8, p=1, dklen=32)
        return hmac.compare_digest(dk.hex(), dk_hex)
    except (ValueError, TypeError):
        return False


DEMO_USERS = [("analyst", "analyst"), ("data_engineer", "data_engineer"), ("auditor", "auditor"),
              ("admin", "admin")]


def seed_demo_users(engine: Engine, password: str) -> int:
    """Create the four simulated-environment users (username == role). They all share `password`
    (DEMO_PASSWORD); this is a demo seed, not an identity provider."""
    created = 0
    with engine.begin() as conn:
        for username, role in DEMO_USERS:
            exists = conn.execute(select(users_table.c.username).where(users_table.c.username == username)).first()
            if not exists:
                conn.execute(users_table.insert().values(username=username, password_hash=hash_password(password),
                                                         role=role, disabled=False))
                created += 1
    return created


# --------------------------------------------------------------------------- loading
def _upsert_stmt(engine: Engine, table: Table, key: list[str]):
    if engine.dialect.name == "postgresql":
        from sqlalchemy.dialects.postgresql import insert
    else:
        from sqlalchemy.dialects.sqlite import insert
    stmt = insert(table)
    return stmt.on_conflict_do_update(index_elements=key,
                                      set_={c.name: stmt.excluded[c.name] for c in table.columns if c.name not in key})


def _to_py(v):
    if v is None or v is pd.NaT:
        return None
    if isinstance(v, float) and v != v:
        return None
    if isinstance(v, pd.Timestamp):
        return v.to_pydatetime()
    if isinstance(v, (Decimal, date, datetime, str, int, float, bool)):
        return v
    if pd.isna(v):
        return None
    return v.item() if hasattr(v, "item") else v


def load_table(engine: Engine, store: DeltaStore, state: StateStore, name: str, *, full: bool = False,
               chunk: int = 5000) -> dict:
    spec, table = SERVED_SPECS[name], TABLES[name]
    key = f"serve.{name}"
    wm = None if full else state.get(key)
    since = pd.Timestamp(wm) if wm else None
    df = store.changed_since(spec, since, spec.business_cols + ["_lake_updated_at"])
    if df.empty:
        return {"table": name, "rows_loaded": 0}
    df = df.rename(columns={"_lake_updated_at": "lake_updated_at"})
    stmt = _upsert_stmt(engine, table, list(spec.key))
    cols = [c.name for c in table.columns]
    n = 0
    with engine.begin() as conn:  # one transaction per table: all-or-nothing
        for start in range(0, len(df), chunk):
            part = df.iloc[start:start + chunk]
            conn.execute(stmt, [{c: _to_py(v) for c, v in zip(cols, row)} for row in part[cols].itertuples(index=False)])
            n += len(part)
    new_wm = df["lake_updated_at"].max()
    state.set(key, new_wm.isoformat())
    return {"table": name, "rows_loaded": n}


def load_all(engine: Engine, store: DeltaStore, state: StateStore, *, full: bool = False) -> list[dict]:
    init_schema(engine)
    return [load_table(engine, store, state, name, full=full) for name in SERVED_SPECS]


def table_counts(engine: Engine) -> dict[str, int]:
    with engine.connect() as conn:
        return {n: conn.execute(select(func.count()).select_from(t)).scalar_one() for n, t in TABLES.items()}


def record_run(engine: Engine, run: dict) -> None:
    import json
    init_schema(engine)
    with engine.begin() as conn:
        conn.execute(runs_table.delete().where(runs_table.c.run_id == run["run_id"]))
        conn.execute(runs_table.insert().values(
            run_id=run["run_id"], started_at=datetime.fromisoformat(run["started_at"]),
            finished_at=datetime.fromisoformat(run["finished_at"]), status=run["status"], mode=run["mode"],
            summary_json=json.dumps(run, default=str)))


def ping(engine: Engine) -> bool:
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        return True
    except Exception:  # noqa: BLE001 - health probe
        return False
