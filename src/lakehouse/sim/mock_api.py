"""Simulated Customer + Transaction REST API (the 'source system' the pipeline ingests from).

Behaviour:
  * API-key authentication (X-API-Key)
  * page / page_size pagination with total_pages and next_page
  * `updated_since` filter (inclusive) so consumers can ingest incrementally
  * optional, DETERMINISTIC fault injection: every Nth request returns 503, every Mth returns
    429 with Retry-After. Deterministic so retry behaviour is testable and demo-able.
"""

from __future__ import annotations

import hmac
import itertools
import math
import os
import re
import sqlite3
import threading
from pathlib import Path

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse

ISO_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")

ENTITIES = {
    "customers": {"table": "customers", "order": "updated_at, rowid"},
    "transactions": {"table": "transactions", "order": "updated_at, rowid"},
}


def create_app(db_path: Path | str, api_key: str, fail_every: int = 0, rate_limit_every: int = 0) -> FastAPI:
    app = FastAPI(title="Simulated Core Banking API (source system)", version="1.0")
    counter = itertools.count(1)
    lock = threading.Lock()
    app.state.request_count = 0

    @app.middleware("http")
    async def fault_injection(request: Request, call_next):
        if request.url.path.startswith("/v1/"):
            with lock:
                n = next(counter)
                app.state.request_count = n
            if fail_every and n % fail_every == 0:
                return JSONResponse({"detail": "simulated upstream failure"}, status_code=503)
            if rate_limit_every and n % rate_limit_every == 0:
                return JSONResponse({"detail": "simulated rate limit"}, status_code=429,
                                    headers={"Retry-After": "1"})
        return await call_next(request)

    def require_key(x_api_key: str | None = Header(default=None)) -> None:
        if not x_api_key or not hmac.compare_digest(x_api_key, api_key):
            raise HTTPException(status_code=401, detail="invalid or missing API key")

    def _page(entity: str, updated_since: str | None, page: int, page_size: int) -> dict:
        if updated_since is not None and not ISO_RE.match(updated_since):
            raise HTTPException(status_code=422, detail="updated_since must look like 2026-11-01T00:00:00Z")
        spec = ENTITIES[entity]
        where, params = "", []
        if updated_since:
            where, params = " WHERE updated_at >= ?", [updated_since]
        con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        con.row_factory = sqlite3.Row
        try:
            total = con.execute(f"SELECT COUNT(*) FROM {spec['table']}{where}", params).fetchone()[0]
            rows = con.execute(
                f"SELECT * FROM {spec['table']}{where} ORDER BY {spec['order']} LIMIT ? OFFSET ?",
                [*params, page_size, (page - 1) * page_size]).fetchall()
        finally:
            con.close()
        total_pages = max(1, math.ceil(total / page_size))
        return {"data": [dict(r) for r in rows], "page": page, "page_size": page_size,
                "total_records": total, "total_pages": total_pages,
                "next_page": page + 1 if page < total_pages else None}

    @app.get("/health")
    def health() -> dict:
        return {"status": "ok"}

    @app.get("/v1/customers", dependencies=[Depends(require_key)])
    def customers(updated_since: str | None = None, page: int = Query(1, ge=1),
                  page_size: int = Query(100, ge=1, le=1000)) -> dict:
        return _page("customers", updated_since, page, page_size)

    @app.get("/v1/transactions", dependencies=[Depends(require_key)])
    def transactions(updated_since: str | None = None, page: int = Query(1, ge=1),
                     page_size: int = Query(100, ge=1, le=1000)) -> dict:
        return _page("transactions", updated_since, page, page_size)

    return app


def app_from_env() -> FastAPI:
    """uvicorn factory: `uvicorn lakehouse.sim.mock_api:app_from_env --factory`"""
    from lakehouse.config import get_settings
    s = get_settings()
    return create_app(s.api_store_path, s.source_api_key,
                      fail_every=int(os.environ.get("MOCK_API_FAIL_EVERY", 0)),
                      rate_limit_every=int(os.environ.get("MOCK_API_RATE_LIMIT_EVERY", 0)))
