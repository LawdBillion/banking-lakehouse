"""Durable pipeline state (watermarks, processed-file registry, downstream stage watermarks).

Writes are atomic (temp file + os.replace) so a crash can never leave a half-written state
file. Single-writer by design: the scheduler runs one pipeline at a time. For multiple
concurrent writers, keep this in a database table with row-level locking instead.
"""

from __future__ import annotations

import json
import os
import threading
from pathlib import Path
from typing import Any


class StateStore:
    def __init__(self, path: Path):
        self.path = Path(path)
        self._lock = threading.Lock()
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def _load(self) -> dict[str, Any]:
        if not self.path.exists():
            return {}
        try:
            return json.loads(self.path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:  # never silently reset watermarks: that would reprocess everything
            raise RuntimeError(f"State file {self.path} is corrupt; refusing to continue ({exc})") from exc

    def get(self, key: str, default: Any = None) -> Any:
        with self._lock:
            return self._load().get(key, default)

    def set(self, key: str, value: Any) -> None:
        with self._lock:
            state = self._load()
            state[key] = value
            tmp = self.path.with_suffix(".tmp")
            tmp.write_text(json.dumps(state, indent=2, sort_keys=True), encoding="utf-8")
            os.replace(tmp, self.path)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return self._load()
