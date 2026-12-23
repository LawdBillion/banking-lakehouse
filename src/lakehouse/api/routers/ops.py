"""Health checks, pipeline run history and the audit log."""

from __future__ import annotations

from fastapi import APIRouter, Depends, Query, Request
from fastapi.responses import JSONResponse

from lakehouse.api import schemas as S
from lakehouse.api.common import MAX_LIMIT, OffsetQ, audit, build_page, equals_filters, run_query
from lakehouse.api.security import CurrentUser, require
from lakehouse.serving import warehouse as wh

router = APIRouter(tags=["ops"])


@router.get("/health")
def health():
    return {"status": "ok"}


@router.get("/ready")
def ready(request: Request):
    if not wh.ping(request.app.state.engine):
        return JSONResponse({"status": "database unavailable"}, status_code=503)
    return {"status": "ready"}


@router.get("/ops/pipeline-runs", response_model=S.Page[S.PipelineRunOut])
def pipeline_runs(request: Request, user: CurrentUser = Depends(require("ops:read")),
                  limit: int = Query(20, ge=1, le=200), offset: int = OffsetQ):
    table = wh.runs_table
    rows, total = run_query(request, table, [], order=[table.c.started_at.desc()], limit=limit, offset=offset)
    audit(request, user, len(rows))
    return build_page(rows, total, limit, offset, S.PipelineRunOut)


@router.get("/audit/log", response_model=S.Page[S.AuditEntryOut])
def audit_log(request: Request, user: CurrentUser = Depends(require("audit:read")), username: str | None = None,
              limit: int = Query(100, ge=1, le=MAX_LIMIT), offset: int = OffsetQ):
    # NOTE: unlike every other data endpoint, reading the audit log does not write an audit entry (behaviour kept from before the refactor)
    table = wh.audit_table
    rows, total = run_query(request, table, equals_filters(table, username=username), order=[table.c.id.desc()],
                            limit=limit, offset=offset)
    return build_page(rows, total, limit, offset, S.AuditEntryOut)
