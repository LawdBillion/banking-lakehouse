"""Raw -> silver: clean, enforce referential integrity, change-detect, merge, quarantine.

Order matters: customers -> accounts -> transactions/payments/loans, because each child entity
is validated against the parent keys already present in silver.

Late-arriving parents: a child row whose parent is not in silver yet (e.g. the customer API was down
for a run) is quarantined as `orphan_*` WITH its original raw record. On every later run those
quarantined orphans are replayed through the same cleaning + integrity checks together with the new
batches, so they flow into silver as soon as their parent arrives - no manual intervention. Rows whose
parent never arrives simply stay in quarantine, visible for investigation.

Crash safety (each step is safe to repeat):
    1. silver MERGE commits            (idempotent: unchanged rows are skipped by hash)
    2. quarantine replaceWhere commits (idempotent: replaces this batch's rejects + the replayed orphans)
    3. raw batches get a _PROCESSED marker
  A crash between any two steps just means the next run repeats the earlier steps as no-ops.
"""

from __future__ import annotations

import json
import logging
import time

import pandas as pd

from lakehouse.ingestion.landing import RawLanding
from lakehouse.transform.cleaning import CLEANERS, split_orphans
from lakehouse.transform.delta_store import DeltaStore, finalize
from lakehouse.transform.schemas import QUARANTINE, SILVER, SILVER_ACCOUNTS, SILVER_CUSTOMERS, TableSpec

log = logging.getLogger(__name__)

ENTITY_ORDER = ["customers", "accounts", "transactions", "payments", "loans"]
# entity -> (foreign-key column, parent spec, parent key, quarantine reason, nullable?)
REFERENCES = {
    "accounts": ("customer_id", SILVER_CUSTOMERS, "customer_id", "orphan_customer", False),
    "transactions": ("account_id", SILVER_ACCOUNTS, "account_id", "orphan_account", False),
    "payments": ("account_id", SILVER_ACCOUNTS, "account_id", "orphan_account", False),
    "loans": ("customer_id", SILVER_CUSTOMERS, "customer_id", "orphan_customer", False),
}
EMPTY_REJECTS = ["reason", "record_json", "_batch_id"]


def _quarantine_frame(entity: str, rejected: pd.DataFrame, run_id: str, stamp: pd.Timestamp) -> pd.DataFrame:
    if rejected.empty:
        return pd.DataFrame(columns=[f.name for f in QUARANTINE.schema])
    return pd.DataFrame({"entity": entity, "batch_id": rejected["_batch_id"].to_numpy(), "run_id": run_id,
                         "reason": rejected["reason"].to_numpy(), "record_json": rejected["record_json"].to_numpy(),
                         "quarantined_at": stamp})


def _replayable_orphans(store: DeltaStore, entity: str, reason: str) -> pd.DataFrame:
    """Quarantined orphans for `entity`, re-expressed as raw rows (with their original batch id)."""
    if not store.exists(QUARANTINE):
        return pd.DataFrame()
    q = store.read(QUARANTINE, columns=["entity", "batch_id", "reason", "record_json"],
                   where=[("entity", "eq", entity), ("reason", "eq", reason)])
    if q.empty:
        return pd.DataFrame()
    raw = pd.DataFrame([json.loads(x) for x in q["record_json"]])
    raw["_batch_id"] = q["batch_id"].to_numpy()
    return raw


def _empty_result(entity: str) -> dict:
    return {"entity": entity, "raw_batches": 0, "rows_in": 0, "rows_clean": 0, "rows_rejected": 0,
            "orphans_quarantined": 0, "orphans_replayed": 0, "duplicates_removed": 0, "inserted": 0, "updated": 0,
            "unchanged": 0, "stale_skipped": 0}


def process_entity(entity: str, *, landing: RawLanding, store: DeltaStore, run_id: str, stamp: pd.Timestamp,
                   engine: str = "pandas") -> dict:
    spec: TableSpec = SILVER[entity]
    batches = landing.pending(entity)
    ref = REFERENCES.get(entity)
    replay = _replayable_orphans(store, entity, ref[3]) if ref else pd.DataFrame()
    if not batches and replay.empty:
        return _empty_result(entity)
    t0 = time.monotonic()
    use_spark = engine == "spark" and entity == "transactions" and bool(batches) and replay.empty
    if use_spark:
        from lakehouse.transform.spark_jobs import clean_transactions_spark  # optional dependency
        res = clean_transactions_spark(batches)
    else:  # (replayed orphans are few; the pandas path handles the mixed input)
        frames = [landing.load_frame(b) for b in batches]
        if not replay.empty:
            frames.append(replay)
        res = CLEANERS[entity](pd.concat(frames, ignore_index=True))

    clean, rejected_parts = res.clean, [res.rejected]
    orphans = 0
    if ref:
        fk, parent, pkey, reason, nullable = ref
        valid = set(store.read(parent, columns=[pkey])[pkey])
        clean, orphan_rows = split_orphans(clean, fk, valid, reason, nullable=nullable)
        orphans = len(orphan_rows)
        rejected_parts.append(orphan_rows)
    else:
        clean = clean.drop(columns=["_raw_json"], errors="ignore")

    up = store.upsert(spec, finalize(clean, spec, run_id, stamp))

    non_empty = [r for r in rejected_parts if not r.empty]
    rejected = pd.concat(non_empty, ignore_index=True) if non_empty else pd.DataFrame(columns=EMPTY_REJECTS)
    ids = ", ".join(f"'{b.batch_id}'" for b in batches) or "''"
    predicate = f"entity = '{entity}' AND (batch_id IN ({ids})" + (f" OR reason = '{ref[3]}')" if ref else ")")
    store.replace_where(QUARANTINE, _quarantine_frame(entity, rejected, run_id, stamp), predicate)
    for b in batches:
        landing.mark_processed(b, run_id)

    out = {"entity": entity, "raw_batches": len(batches), **{k: v for k, v in res.stats.items()
                                                              if k != "rejected_by_reason"},
           "rejected_by_reason": dict(pd.Series(rejected["reason"]).value_counts()) if not rejected.empty else {},
           "orphans_quarantined": orphans, "orphans_replayed": len(replay), "inserted": up.inserted,
           "updated": up.updated, "unchanged": up.unchanged, "stale_skipped": up.stale_skipped,
           "delta_version": up.delta_version, "engine": engine, "duration_s": round(time.monotonic() - t0, 3)}
    # the cleaning stats count orphan rows as "clean"; report them separately and keep the identity exact:
    #   rows_in == rows_clean + rows_rejected + orphans_quarantined + duplicates_removed
    out["rows_clean"] = res.stats["rows_clean"] - orphans
    log.info("silver.%s: in=%d clean=%d rejected=%d orphans=%d (replayed %d) dupes=%d | +%d new, %d updated, %d unchanged",
             entity, out["rows_in"], out["rows_clean"], out["rows_rejected"], orphans, len(replay),
             out["duplicates_removed"], up.inserted, up.updated, up.unchanged)
    return out
