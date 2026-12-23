"""Delta Lake access layer: reads, change-detecting upserts, appends, maintenance.

Why change detection happens BEFORE the Delta MERGE:
  every row carries `row_hash` (SHA-256 over its business columns). Incoming rows are compared
  with the table's (key, row_hash, updated_at), classified as
      inserted   key not in the table
      updated    key exists, hash differs, incoming is not older
      unchanged  key exists, hash identical          -> skipped (no rewrite, no new file)
      stale      incoming `updated_at` older than stored -> skipped (late/out-of-order replay)
  and only inserted + updated rows are merged. Re-running any batch is therefore a no-op.

READ-PATH NOTE: scans go through `read()` and run single-threaded by default, because the multi-threaded Arrow scanner
over delta-rs was unreliable on a small machine. Set LAKEHOUSE_ARROW_THREADS=1 to enable parallel scans.
"""

from __future__ import annotations

import hashlib
import logging
import os
from dataclasses import asdict, dataclass
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pandas as pd
from deltalake import DeltaTable, write_deltalake

from lakehouse.transform.schemas import TableSpec, to_arrow

log = logging.getLogger(__name__)
ARROW_THREADS = os.environ.get("LAKEHOUSE_ARROW_THREADS", "0") == "1"
_SEP = "\x1f"


def _canon(v) -> str:
    if v is None or (not isinstance(v, (str, bytes)) and pd.isna(v)):
        return ""
    if isinstance(v, pd.Timestamp):
        return v.tz_convert("UTC").strftime("%Y-%m-%dT%H:%M:%S.%f") if v.tzinfo else v.strftime("%Y-%m-%dT%H:%M:%S.%f")
    if isinstance(v, datetime):
        return v.isoformat()
    if isinstance(v, date):
        return v.isoformat()
    if isinstance(v, Decimal):
        return format(v, "f")
    if isinstance(v, float):
        return repr(v)
    return str(v)


def compute_row_hash(df: pd.DataFrame, cols: list[str]) -> pd.Series:
    if df.empty:
        return pd.Series([], dtype=object, index=df.index)
    joined = df[cols[0]].map(_canon)
    for c in cols[1:]:
        joined = joined + _SEP + df[c].map(_canon)
    return joined.map(lambda s: hashlib.sha256(s.encode("utf-8")).hexdigest())


def finalize(df: pd.DataFrame, spec: TableSpec, run_id: str, stamp: pd.Timestamp) -> pd.DataFrame:
    """Attach lineage + row hash. `stamp` is the pipeline run's start time and is what downstream
    stages use as their incremental watermark (`_lake_updated_at`)."""
    out = df.copy()
    out["row_hash"] = compute_row_hash(out, spec.hash_cols)
    out["_run_id"] = run_id
    out["_lake_updated_at"] = stamp
    return out


@dataclass
class UpsertResult:
    table: str
    incoming: int = 0
    inserted: int = 0
    updated: int = 0
    unchanged: int = 0
    stale_skipped: int = 0
    delta_version: int | None = None

    def to_dict(self) -> dict:
        return asdict(self)


class DeltaStore:
    def __init__(self, root: Path):
        self.root = Path(root)

    def uri(self, spec: TableSpec) -> str:
        return str(self.root / spec.layer / spec.name)

    def exists(self, spec: TableSpec) -> bool:
        return DeltaTable.is_deltatable(self.uri(spec))

    def version(self, spec: TableSpec) -> int | None:
        return DeltaTable(self.uri(spec)).version() if self.exists(spec) else None

    # ------------------------------------------------------------------ reads
    def read(self, spec: TableSpec, columns: list[str] | None = None,
             where: list[tuple[str, str, object]] | None = None) -> pd.DataFrame:
        """Read selected columns, filtering in pandas batch by batch. `where` = [(column, "isin"|"eq"|"gt", value), ...] (AND).

        Filters are deliberately NOT pushed into the Arrow scanner: after a Delta MERGE, delta-rs rewrites files
        with string_view columns while the dataset schema still says string, and any pushed-down predicate that
        reaches row-group statistics then fails with "no kernel matching input types (string, string_view)"
        (reproduced for small value sets - i.e. exactly the typical incremental batch). Column pruning still
        applies, so only the needed columns are read. On Spark/Fabric use the engine's native Delta pushdown.
        """
        names = columns or [f.name for f in spec.schema]
        if not self.exists(spec):
            return pd.DataFrame(columns=names)
        where = where or []
        read_cols = list(dict.fromkeys([*names, *[w[0] for w in where]]))
        def keep(df: pd.DataFrame) -> pd.DataFrame:
            for col, op, value in where:
                if op == "isin":
                    df = df[df[col].isin(value)]
                elif op == "eq":
                    df = df[df[col] == value]
                elif op == "gt":
                    df = df[df[col] > value]
                else:
                    raise ValueError(f"unsupported filter op {op!r}")
            return df[names]

        dataset = DeltaTable(self.uri(spec)).to_pyarrow_dataset()
        # filter one record batch at a time, so memory grows with the matching rows rather than the table
        batches = dataset.to_batches(columns=read_cols, use_threads=ARROW_THREADS)
        parts = [keep(b.to_pandas(use_threads=ARROW_THREADS)) for b in batches if b.num_rows]
        parts = [p for p in parts if not p.empty]
        if not parts:
            parts = [keep(dataset.schema.empty_table().select(read_cols).to_pandas())]
        return pd.concat(parts, ignore_index=True)

    def changed_since(self, spec: TableSpec, stamp: pd.Timestamp | None, columns: list[str] | None = None) -> pd.DataFrame:
        """Rows whose `_lake_updated_at` is strictly after `stamp` (all rows if stamp is None)."""
        where = [("_lake_updated_at", "gt", stamp)] if stamp is not None else None
        return self.read(spec, columns=columns, where=where)

    def count(self, spec: TableSpec) -> int:
        return len(self.read(spec, columns=[spec.key[0] if spec.key else spec.schema.names[0]])) if self.exists(spec) else 0

    # ------------------------------------------------------------------ writes
    def upsert(self, spec: TableSpec, df: pd.DataFrame) -> UpsertResult:
        res = UpsertResult(table=spec.full_name, incoming=len(df))
        if df.empty:
            res.delta_version = self.version(spec)
            return res
        key = list(spec.key)
        if df.duplicated(key).any():
            raise ValueError(f"{spec.full_name}: incoming batch has duplicate keys; dedupe before upsert")

        if not self.exists(spec):
            write_deltalake(self.uri(spec), to_arrow(df, spec), mode="overwrite")
            res.inserted = len(df)
            res.delta_version = self.version(spec)
            return res

        cols = key + ["row_hash"] + ([spec.order_col] if spec.order_col else [])
        existing = self.read(spec, columns=cols)
        joined = df[cols].merge(existing, on=key, how="left", suffixes=("", "_old"), indicator=True)
        is_new = (joined["_merge"] == "left_only").to_numpy()
        same = ((~is_new) & (joined["row_hash"] == joined["row_hash_old"])).to_numpy()
        if spec.order_col:
            stale = ((~is_new) & (~same) & (joined[spec.order_col] < joined[f"{spec.order_col}_old"])).to_numpy()
        else:
            stale = pd.Series(False, index=joined.index).to_numpy()
        write_mask = ~(same | stale)
        res.inserted, res.unchanged, res.stale_skipped = int(is_new.sum()), int(same.sum()), int(stale.sum())
        res.updated = int(write_mask.sum()) - res.inserted

        if write_mask.any():
            dt = DeltaTable(self.uri(spec))
            predicate = " AND ".join(f"t.{k} = s.{k}" for k in key)
            guard = "s.row_hash <> t.row_hash" + (f" AND s.{spec.order_col} >= t.{spec.order_col}" if spec.order_col else "")
            metrics = (dt.merge(source=to_arrow(df[write_mask], spec), predicate=predicate, source_alias="s",
                                target_alias="t")
                       .when_matched_update_all(predicate=guard).when_not_matched_insert_all().execute())
            if (metrics.get("num_target_rows_inserted"), metrics.get("num_target_rows_updated")) != (res.inserted, res.updated):
                log.warning("%s: merge metrics %s differ from change detection (%s inserted / %s updated)",
                            spec.full_name, {k: metrics.get(k) for k in ("num_target_rows_inserted", "num_target_rows_updated")},
                            res.inserted, res.updated)
        res.delta_version = self.version(spec)
        return res

    def append(self, spec: TableSpec, df: pd.DataFrame) -> int:
        if df.empty:
            return 0
        write_deltalake(self.uri(spec), to_arrow(df, spec), mode="append")
        return len(df)

    def replace_where(self, spec: TableSpec, df: pd.DataFrame, predicate: str) -> int:
        """Atomically replace the rows matching `predicate` with `df` (Delta replaceWhere). Used for
        quarantine so re-processing a raw batch replaces its rejects instead of duplicating them.
        `predicate` is built from code constants / our own batch ids, never from external input."""
        if not self.exists(spec):
            return self.append(spec, df) if not df.empty else 0
        if df.empty:
            DeltaTable(self.uri(spec)).delete(predicate)
            return 0
        write_deltalake(self.uri(spec), to_arrow(df, spec), mode="overwrite", predicate=predicate)
        return len(df)

    # ------------------------------------------------------------------ ops
    def history(self, spec: TableSpec, limit: int = 10) -> list[dict]:
        return DeltaTable(self.uri(spec)).history(limit) if self.exists(spec) else []

    def maintenance(self, spec: TableSpec, retention_hours: int = 168, dry_run: bool = True) -> dict:
        """Compact small files; VACUUM files older than the retention window (default 7 days)."""
        dt = DeltaTable(self.uri(spec))
        compact = dt.optimize.compact()
        removed = dt.vacuum(retention_hours=retention_hours, dry_run=dry_run, enforce_retention_duration=True)
        return {"files_added": compact.get("numFilesAdded"), "files_removed": compact.get("numFilesRemoved"),
                "vacuum_candidates" if dry_run else "vacuumed": len(removed)}
