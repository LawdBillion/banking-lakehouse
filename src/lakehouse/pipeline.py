"""End-to-end orchestration: ingest -> raw -> silver -> gold -> serving.

Failure policy
  * A failing SOURCE does not stop the other sources (its error is recorded, status = "partial");
    raw batches already landed for it are still processed.
  * A failing silver/gold/serving STAGE stops the run (status = "failed") and leaves every watermark
    where it was, so the next run safely redoes the work.
  * Every stage is idempotent, so re-running after any failure is always safe.
"""

from __future__ import annotations

import json
import logging
import time
import traceback
import uuid
from datetime import UTC, datetime

import httpx
import pandas as pd

from lakehouse.config import Settings
from lakehouse.ingestion.http_client import RetryPolicy
from lakehouse.ingestion.landing import RawLanding
from lakehouse.ingestion.sources import IngestResult, ingest_api, ingest_db_table, ingest_files
from lakehouse.ingestion.state import StateStore
from lakehouse.serving import warehouse
from lakehouse.transform.delta_store import DeltaStore
from lakehouse.transform.gold import build_gold
from lakehouse.transform.schemas import QUARANTINE
from lakehouse.transform.silver import ENTITY_ORDER, process_entity

log = logging.getLogger(__name__)
PAYMENT_COLUMNS = {"payment_id", "account_id", "amount", "status", "payment_date", "updated_at"}


def _utcnow() -> datetime:
    return datetime.now(UTC)


def run_pipeline(settings: Settings, *, mode: str = "incremental", engine: str = "pandas",
                 http_client: httpx.Client | None = None, retry_policy: RetryPolicy | None = None) -> dict:
    """mode: 'incremental' (watermarks / file hashes) or 'full' (ignore them and re-read everything)."""
    if mode not in ("incremental", "full"):
        raise ValueError("mode must be 'incremental' or 'full'")
    started = _utcnow()
    run_id = f"run_{started:%Y%m%dT%H%M%S}_{uuid.uuid4().hex[:4]}"
    stamp = pd.Timestamp(started)
    t0 = time.monotonic()
    run: dict = {"run_id": run_id, "mode": mode, "engine": engine, "started_at": started.isoformat(), "status": "success",
                 "ingestion": [], "silver": [], "gold": None, "serving": [], "errors": []}

    state = StateStore(settings.state_path)
    landing = RawLanding(settings.raw_dir)
    store = DeltaStore(settings.lake_dir / "delta")
    wh = warehouse.make_engine(settings.warehouse_url)
    policy = retry_policy or RetryPolicy(max_attempts=settings.max_retries)
    own_client = http_client is None
    client = http_client or httpx.Client(base_url=settings.source_api_url, timeout=settings.http_timeout)
    from sqlalchemy import create_engine
    core = create_engine(settings.core_db_url)

    def guarded(name: str, fn) -> IngestResult | None:
        try:
            r = fn()
            run["ingestion"].append(r.to_dict())
            if r.errors:
                run["status"] = "partial"
                run["errors"].extend(f"{name}: {e}" for e in r.errors)
            return r
        except Exception as exc:  # noqa: BLE001 - one bad source must not stop the others
            log.error("ingest %s failed: %s", name, exc)
            run["status"] = "partial"
            run["errors"].append(f"{name}: {type(exc).__name__}: {exc}")
            run["ingestion"].append({"source": name, "entity": name, "status": "failed", "errors": [str(exc)]})
            return None

    try:
        # ---------------- 1. ingestion (four methods)
        guarded("customers", lambda: ingest_api(
            source="customer_api", entity="customers", path="/v1/customers", client=client, api_key=settings.source_api_key,
            state=state, landing=landing, policy=policy, page_size=settings.page_size, mode=mode))
        guarded("transactions", lambda: ingest_api(
            source="transaction_api", entity="transactions", path="/v1/transactions", client=client,
            api_key=settings.source_api_key, state=state, landing=landing, policy=policy,
            page_size=settings.page_size, mode=mode))
        guarded("accounts", lambda: ingest_db_table(
            source="core_banking_db", entity="accounts", table="accounts", order_by="updated_at, account_id",
            engine=core, state=state, landing=landing, mode=mode))
        guarded("payments", lambda: ingest_files(
            source="payments_csv", entity="payments", directory=settings.payments_dir, pattern="payments_*.csv",
            fmt="csv", state=state, landing=landing, mode=mode, required_columns=PAYMENT_COLUMNS))
        guarded("loans", lambda: ingest_files(
            source="loans_json", entity="loans", directory=settings.loans_dir, pattern="loans_batch_*.json",
            fmt="json", state=state, landing=landing, mode=mode))

        # ---------------- 2. silver
        for entity in ENTITY_ORDER:
            run["silver"].append(process_entity(entity, landing=landing, store=store, run_id=run_id, stamp=stamp,
                                                engine=engine,
                                                max_orphan_retries=settings.max_orphan_retries))

        # ---------------- 3. gold (incremental off silver's _lake_updated_at)
        gold_wm = state.get("gold.watermark")
        since = None if mode == "full" or not gold_wm else pd.Timestamp(gold_wm)
        run["gold"] = build_gold(store, run_id, stamp, since)
        state.set("gold.watermark", stamp.isoformat())

        # ---------------- 4. provisioning database
        run["serving"] = warehouse.load_all(wh, store, state, full=(mode == "full"))
    except Exception as exc:  # noqa: BLE001
        run["status"] = "failed"
        run["errors"].append(f"{type(exc).__name__}: {exc}")
        run["traceback"] = traceback.format_exc()
        log.error("pipeline failed: %s", exc)
    finally:
        if own_client:
            client.close()
        core.dispose()

    finished = _utcnow()
    run["finished_at"], run["duration_s"] = finished.isoformat(), round(time.monotonic() - t0, 2)
    run["quarantine_rows_total"] = store.count(QUARANTINE)
    runs_dir = settings.state_path.parent / "runs"
    runs_dir.mkdir(parents=True, exist_ok=True)
    (runs_dir / f"{run_id}.json").write_text(json.dumps(run, indent=2, default=str), encoding="utf-8")
    try:
        warehouse.record_run(wh, run)
    except Exception as exc:  # noqa: BLE001 - run log is best-effort
        log.warning("could not record run in warehouse: %s", exc)
    wh.dispose()
    log.info("%s finished: %s in %.1fs", run_id, run["status"], run["duration_s"])
    return run


def summarize(run: dict) -> str:
    """Compact human-readable summary of one run (used by the CLI and the demo)."""
    lines = [f"{run['run_id']}  status={run['status']}  mode={run['mode']}  {run.get('duration_s', 0)}s"]
    lines.append("  ingestion:")
    for r in run["ingestion"]:
        extra = f"files={r.get('files_ingested', 0)} skipped={r.get('files_skipped', 0)}" if "files_ingested" in r and (
            r.get("files_ingested") or r.get("files_skipped")) else f"wm→{r.get('watermark_after')}"
        lines.append(f"    {r['entity']:<13} {r['status']:<6} records={r.get('records', 0):<6} "
                     f"retries={r.get('http_retries', 0):<3} {extra}")
    lines.append("  silver (in → clean | rejected, orphans, dupes | new / updated / unchanged):")
    for s in run["silver"]:
        lines.append(f"    {s['entity']:<13} {s['rows_in']:>6} → {s['rows_clean']:<6}| rej={s['rows_rejected']:<4} "
                     f"orph={s['orphans_quarantined']:<3} dup={s['duplicates_removed']:<4}| "
                     f"{s['inserted']:>5} / {s['updated']:<5} / {s['unchanged']:<5}")
    if run.get("gold"):
        g = run["gold"]
        lines.append(f"  gold: recomputed {g['customers_recomputed']} customers, {g['accounts_recomputed']} accounts, "
                     f"{g['dates_recomputed']} dates")
    lines.append("  serving: " + ", ".join(f"{s['table']}={s['rows_loaded']}" for s in run["serving"]))
    for e in run["errors"]:
        lines.append(f"  ERROR: {e}")
    return "\n".join(lines)
