"""The four ingestion methods: REST API, relational database, CSV files, JSON files.

Incremental design (applies to API + DB sources):
  * state key holds the highest `updated_at` seen so far (the WATERMARK)
  * next run asks the source for `updated_at >= watermark` (inclusive on purpose: rows sharing
    the boundary timestamp are never missed; the re-delivered boundary rows are absorbed by the
    idempotent hash-based merge downstream)
  * the watermark advances only AFTER the raw batch has been committed atomically. A crash in
    between means the next run re-reads the same window: at-least-once delivery, never loss.

File sources track (file name -> sha256). A new name, or a changed hash, means "ingest it".
"""

from __future__ import annotations

import csv
import json
import logging
import re
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path

import httpx
from sqlalchemy import text
from sqlalchemy.engine import Engine

from lakehouse.ingestion.http_client import CallStats, RetryPolicy, paginate
from lakehouse.ingestion.landing import RawLanding, sha256_file
from lakehouse.ingestion.state import StateStore

log = logging.getLogger(__name__)
_IDENT = re.compile(r"^[a-z_][a-z0-9_]*$")


@dataclass
class IngestResult:
    source: str
    entity: str
    mode: str
    status: str = "ok"  # ok | empty | failed
    records: int = 0
    batch_id: str | None = None
    watermark_before: str | None = None
    watermark_after: str | None = None
    files_ingested: int = 0
    files_skipped: int = 0
    http_requests: int = 0
    http_retries: int = 0
    duration_s: float = 0.0
    errors: list[str] = field(default_factory=list)

    def to_dict(self) -> dict:
        return asdict(self)


def _advance_watermark(state: StateStore, key: str, before: str | None, after: str | None, batch_id: str) -> str | None:
    new = max(x for x in (before, after) if x) if (before or after) else None
    state.set(key, {"watermark": new, "last_batch_id": batch_id})
    return new


# --------------------------------------------------------------------------- 1. REST API
def ingest_api(*, source: str, entity: str, path: str, client: httpx.Client, api_key: str, state: StateStore,
               landing: RawLanding, policy: RetryPolicy, page_size: int, mode: str) -> IngestResult:
    t0 = time.monotonic()
    key = f"api.{entity}"
    wm = None if mode == "full" else (state.get(key) or {}).get("watermark")
    res = IngestResult(source=source, entity=entity, mode=mode, watermark_before=wm)
    stats = CallStats()

    def records():
        for page in paginate(client, path, params={"updated_since": wm} if wm else {}, page_size=page_size,
                             headers={"X-API-Key": api_key}, policy=policy, stats=stats):
            yield from page

    try:
        batch = landing.land_stream(source=source, entity=entity, records=records(), mode=mode,
                                    watermark_field="updated_at", watermark_from=wm)
    finally:
        res.http_requests, res.http_retries = stats.requests, stats.retries
        res.duration_s = round(time.monotonic() - t0, 3)
    if batch is None:
        res.status = "empty"
        res.watermark_after = wm
        return res
    res.records, res.batch_id = batch.record_count, batch.batch_id
    res.watermark_after = _advance_watermark(state, key, wm, batch.manifest["watermark_to"], batch.batch_id)
    res.duration_s = round(time.monotonic() - t0, 3)
    return res


# --------------------------------------------------------------------------- 2. relational database
def ingest_db_table(*, source: str, entity: str, table: str, order_by: str, engine: Engine, state: StateStore,
                    landing: RawLanding, mode: str) -> IngestResult:
    """Watermark-based extract from a relational table. The table/order columns come from code,
    never from user input, and are validated against a strict identifier pattern anyway; the
    watermark value is always a bound parameter."""
    if not _IDENT.match(table) or not all(_IDENT.match(c.strip()) for c in order_by.split(",")):
        raise ValueError("table/order_by must be plain identifiers")
    t0 = time.monotonic()
    key = f"db.{entity}"
    wm = None if mode == "full" else (state.get(key) or {}).get("watermark")
    res = IngestResult(source=source, entity=entity, mode=mode, watermark_before=wm)
    sql = f"SELECT * FROM {table}" + (" WHERE updated_at >= :wm" if wm else "") + f" ORDER BY {order_by}"
    with engine.connect() as conn:
        result = conn.execution_options(stream_results=True).execute(text(sql), {"wm": wm} if wm else {})
        batch = landing.land_stream(source=source, entity=entity, records=(dict(r._mapping) for r in result),
                                    mode=mode, watermark_field="updated_at", watermark_from=wm)
    if batch is None:
        res.status, res.watermark_after = "empty", wm
    else:
        res.records, res.batch_id = batch.record_count, batch.batch_id
        res.watermark_after = _advance_watermark(state, key, wm, batch.manifest["watermark_to"], batch.batch_id)
    res.duration_s = round(time.monotonic() - t0, 3)
    return res


# --------------------------------------------------------------------------- 3 + 4. CSV / JSON files
def _validate_csv(path: Path, required: set[str]) -> int:
    with path.open(newline="", encoding="utf-8") as fh:
        reader = csv.reader(fh)
        header = next(reader, None)
        if header is None:
            raise ValueError("file is empty")
        missing = required - {h.strip() for h in header}
        if missing:
            raise ValueError(f"missing required columns: {sorted(missing)}")
        return sum(1 for _ in reader)


def _validate_json(path: Path) -> int:
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict) or not isinstance(payload.get("records"), list):
        raise ValueError("expected an object with a 'records' array")
    return len(payload["records"])


def ingest_files(*, source: str, entity: str, directory: Path, pattern: str, fmt: str, state: StateStore,
                 landing: RawLanding, mode: str, required_columns: set[str] | None = None) -> IngestResult:
    t0 = time.monotonic()
    key = f"files.{entity}"
    done: dict[str, str] = dict((state.get(key) or {}).get("files", {}))
    res = IngestResult(source=source, entity=entity, mode=mode)
    for f in sorted(directory.glob(pattern)):
        digest = sha256_file(f)
        if mode != "full" and done.get(f.name) == digest:
            res.files_skipped += 1
            continue
        try:
            n = _validate_csv(f, required_columns or set()) if fmt == "csv" else _validate_json(f)
        except Exception as exc:  # bad file: report it, keep going, retry next run (not marked as done)
            res.errors.append(f"{f.name}: {exc}")
            log.error("skipping %s: %s", f.name, exc)
            continue
        batch = landing.land_file(source=source, entity=entity, file_path=f,
                                  fmt="csv" if fmt == "csv" else "json_wrapped", record_count=n, mode=mode)
        done[f.name] = digest
        state.set(key, {"files": done})  # persist per file so a crash mid-run loses nothing
        res.files_ingested += 1
        res.records += n
        res.batch_id = batch.batch_id
    res.status = "failed" if res.errors and not res.files_ingested else ("ok" if res.files_ingested else "empty")
    res.duration_s = round(time.monotonic() - t0, 3)
    return res
