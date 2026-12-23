# Architecture notes

## Layers

| Layer | Location (local) | Contents | Mutability |
|---|---|---|---|
| Raw / bronze | `data/lake/raw/<entity>/ingest_date=…/batch_id=…/` | exactly what the source sent (`data.jsonl` or the original CSV/JSON file) + `_manifest.json` (counts, SHA-256, watermark range) | immutable; a `_PROCESSED` marker is added once silver has absorbed the batch |
| Silver | `data/lake/delta/silver/<entity>` | typed, cleaned, de-duplicated, referentially valid rows; one row per business key; lineage columns `_run_id`, `_batch_id`, `_lake_updated_at`, `row_hash` | Delta MERGE |
| Gold | `data/lake/delta/gold/…` | `customer_360`, `account_summary`, `daily_transactions` | Delta MERGE (incremental) |
| Quarantine | `data/lake/delta/quarantine/records` | rejected rows with a reason + original raw record | replaceWhere per batch (idempotent) |
| Serving | PostgreSQL (SQLite locally) | silver + gold tables generated from the same schemas, plus `users`, `pipeline_runs`, `api_audit_log` | upsert on primary key |

Raw batches are written to a `_tmp` directory and published with a single atomic rename, so a reader never sees a
half-written batch and a failed extract leaves nothing behind.

## One run

```
ingest (5 sources, each isolated)  →  silver (customers → accounts → transactions, payments, loans)
   →  gold (only what changed)  →  serving load (only what changed)  →  run record
```

Order inside silver matters because children are validated against parents already in silver.

## Failure modes and what happens

| Failure | Behaviour |
|---|---|
| Source API returns 5xx / 429 / times out | retried with exponential backoff + jitter (honours `Retry-After`, capped at 60 s); per page, not per extract |
| Source API returns 401/403/404/422 | fails fast – retrying a bad credential only hides the bug |
| One source stays down | run status `partial`; other sources still land and process; its watermark does not move |
| Crash mid-extract | temp batch deleted, watermark not advanced → next run re-reads the window |
| Crash between silver MERGE and the `_PROCESSED` marker | next run redoes the batch; every step is idempotent (hash check, replaceWhere) |
| Gold or serving step fails | run status `failed`, their watermarks untouched, nothing half-published; next run redoes them |
| Child row arrives before its parent | quarantined as `orphan_*` with its raw record; replayed on every later run until the parent exists |
| Bad value (unparseable amount, invalid id…) | rejected to quarantine with a machine-readable reason; never silently dropped |
| Corrupt state file | refuses to continue (silently resetting watermarks would reprocess everything) |

Row accounting is an asserted invariant for every entity:
`rows_in = rows_clean + rows_rejected + orphans_quarantined + duplicates_removed`.

## Cleaning policy

Reject when a record is unusable (bad key, unparseable amount/timestamp, invalid business value). Fix when it is
recoverable (casing, whitespace, phone → E.164, `R 1,250.50` → `1250.50`, province abbreviations). Default and count
when an optional attribute is missing. Timestamps without an offset are UTC; ambiguous `dd/mm` dates are read day-first
(South African convention); money is `DECIMAL(18,2)` end to end.

## Why these choices

- **delta-rs instead of Spark for the Delta layer** – runs anywhere with no JVM, so tests and the demo are fast and the
  project is easy to clone. There is also a PySpark version of transaction cleaning, compared against pandas by a parity test.
- **Hash-based change detection before MERGE** – Delta rewrites whole files for any changed row, so suppressing no-op
  updates avoids pointless write amplification.
- **Gold built from "what changed" rather than a rebuild** – correct only because the metrics are lifetime/current
  state; rolling-window KPIs belong in the BI layer.
- **Role looked up per request** – revocation is immediate; JWT claims are never trusted for authorisation.
- **Serving schema generated from the Delta schemas** – the API's tables cannot drift from the curated layer.

## Operational commands

```
lakehouse run [--mode full] [--engine spark]   one run (exit code 0 success / 2 partial / 1 failed)
lakehouse schedule --interval 300              repeat until stopped (SIGTERM-safe)
lakehouse status                               watermarks, Delta table versions, quarantine summary, serving counts
lakehouse maintain [--vacuum]                  OPTIMIZE every table; VACUUM (dry run unless --vacuum)
```
Each run writes `data/state/runs/<run_id>.json` (full per-entity accounting) and a row in `pipeline_runs`.
