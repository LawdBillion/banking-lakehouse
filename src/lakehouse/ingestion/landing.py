"""Raw landing zone (the 'bronze' layer): data exactly as received, immutable, auditable.

Layout:  raw/<entity>/ingest_date=YYYY-MM-DD/batch_id=<id>/{data.jsonl | original file}
                                                          /_manifest.json   (counts, checksums, watermarks)
                                                          /_PROCESSED       (written once silver has absorbed it)

A batch directory is built under raw/<entity>/_tmp and moved into place with one atomic rename,
so readers never observe a half-written batch.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pandas as pd

ISO_Z = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")


def json_default(o: Any) -> str:
    if isinstance(o, datetime):
        o = o if o.tzinfo else o.replace(tzinfo=UTC)
        return o.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    if isinstance(o, (date, Decimal)):
        return str(o)
    return str(o)


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


@dataclass
class Batch:
    entity: str
    path: Path
    manifest: dict

    @property
    def batch_id(self) -> str:
        return self.manifest["batch_id"]

    @property
    def fmt(self) -> str:
        return self.manifest["format"]

    @property
    def files(self) -> list[Path]:
        return [self.path / f["name"] for f in self.manifest["files"]]

    @property
    def record_count(self) -> int:
        return self.manifest["record_count"]


class RawLanding:
    def __init__(self, raw_dir: Path):
        self.raw_dir = Path(raw_dir)

    # ------------------------------------------------------------------ writing
    @staticmethod
    def _new_batch_id(now: datetime) -> str:
        return f"{now:%Y%m%dT%H%M%S}_{uuid.uuid4().hex[:6]}"

    def _commit(self, entity: str, tmp: Path, manifest: dict, now: datetime) -> Batch:
        for f in manifest["files"]:
            f["bytes"] = (tmp / f["name"]).stat().st_size
            f["sha256"] = sha256_file(tmp / f["name"])
        (tmp / "_manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        final = self.raw_dir / entity / f"ingest_date={now:%Y-%m-%d}" / f"batch_id={manifest['batch_id']}"
        final.parent.mkdir(parents=True, exist_ok=True)
        os.replace(tmp, final)  # atomic publish
        return Batch(entity, final, manifest)

    def land_stream(self, *, source: str, entity: str, records: Iterable[dict], mode: str,
                    watermark_field: str | None = None, watermark_from: str | None = None,
                    extra: dict | None = None) -> Batch | None:
        """Stream records to JSON-lines without holding them in memory. Returns None if empty."""
        now = datetime.now(UTC)
        batch_id = self._new_batch_id(now)
        tmp = self.raw_dir / entity / "_tmp" / batch_id
        tmp.mkdir(parents=True)
        count, wm_max, bad_wm = 0, None, 0
        try:
            with (tmp / "data.jsonl").open("w", encoding="utf-8") as fh:
                for rec in records:
                    fh.write(json.dumps(rec, ensure_ascii=False, default=json_default) + "\n")
                    count += 1
                    if watermark_field:
                        v = rec.get(watermark_field)
                        if isinstance(v, datetime):
                            v = json_default(v)
                        if isinstance(v, str) and ISO_Z.match(v):
                            wm_max = v if wm_max is None or v > wm_max else wm_max
                        else:
                            bad_wm += 1
        except BaseException:
            shutil.rmtree(tmp, ignore_errors=True)
            raise
        if count == 0:
            shutil.rmtree(tmp, ignore_errors=True)
            return None
        manifest = {"source": source, "entity": entity, "batch_id": batch_id, "format": "jsonl",
                    "ingested_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "record_count": count, "mode": mode,
                    "watermark_field": watermark_field, "watermark_from": watermark_from, "watermark_to": wm_max,
                    "records_with_unusable_watermark": bad_wm, "files": [{"name": "data.jsonl"}], "extra": extra or {}}
        return self._commit(entity, tmp, manifest, now)

    def land_file(self, *, source: str, entity: str, file_path: Path, fmt: str, record_count: int, mode: str,
                  extra: dict | None = None) -> Batch:
        """Copy a source file into the raw zone byte-for-byte (original name kept)."""
        now = datetime.now(UTC)
        batch_id = self._new_batch_id(now)
        tmp = self.raw_dir / entity / "_tmp" / batch_id
        tmp.mkdir(parents=True)
        shutil.copyfile(file_path, tmp / file_path.name)
        manifest = {"source": source, "entity": entity, "batch_id": batch_id, "format": fmt,
                    "ingested_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "record_count": record_count, "mode": mode,
                    "origin_file": file_path.name, "files": [{"name": file_path.name}], "extra": extra or {}}
        return self._commit(entity, tmp, manifest, now)

    # ------------------------------------------------------------------ reading
    def pending(self, entity: str) -> list[Batch]:
        """Batches not yet absorbed by the silver layer, oldest first."""
        out = []
        for mf in (self.raw_dir / entity).glob("ingest_date=*/batch_id=*/_manifest.json"):
            if not (mf.parent / "_PROCESSED").exists():
                out.append(Batch(entity, mf.parent, json.loads(mf.read_text(encoding="utf-8"))))
        return sorted(out, key=lambda b: (b.manifest["ingested_at"], b.batch_id))

    def mark_processed(self, batch: Batch, run_id: str) -> None:
        (batch.path / "_PROCESSED").write_text(run_id, encoding="utf-8")

    @staticmethod
    def load_frame(batch: Batch) -> pd.DataFrame:
        """Read a batch into a DataFrame of *raw* values (nothing is interpreted here)."""
        if batch.fmt == "jsonl":
            with batch.files[0].open(encoding="utf-8") as fh:
                df = pd.DataFrame([json.loads(line) for line in fh if line.strip()])
        elif batch.fmt == "csv":
            df = pd.read_csv(batch.files[0], dtype=str, keep_default_na=False, na_values=[""], encoding="utf-8")
        elif batch.fmt == "json_wrapped":  # {"records": [...]} with nested objects
            payload = json.loads(batch.files[0].read_text(encoding="utf-8"))
            df = pd.json_normalize(payload["records"], sep="_")
        else:
            raise ValueError(f"unknown raw format {batch.fmt!r}")
        df["_batch_id"] = batch.batch_id
        return df
