"""Helpers shared by the API routers: paging, filtering, ID validation and audit logging."""

from __future__ import annotations

import re
from collections.abc import Callable
from datetime import date

from fastapi import HTTPException, Query, Request
from sqlalchemy import Column, Table, and_, func, select

from lakehouse.api import schemas as S
from lakehouse.api.security import CurrentUser, write_audit

MAX_LIMIT = 1000
LimitQ = Query(100, ge=1, le=MAX_LIMIT, description=f"Page size (max {MAX_LIMIT})")
OffsetQ = Query(0, ge=0, le=10_000_000)
StatusQ = Query(None, alias="status")  # `status` would shadow fastapi.status, so handlers name the parameter `status_`

ID_PATTERNS = {"customer": re.compile(r"^C\d{6}$"), "account": re.compile(r"^A\d{7}$")}


def check_id(kind: str, value: str) -> str:
    if not ID_PATTERNS[kind].match(value):
        raise HTTPException(422, f"{kind}_id must match {ID_PATTERNS[kind].pattern}")
    return value


def check_date_order(date_from: date | None, date_to: date | None) -> None:
    if date_from and date_to and date_from > date_to:
        raise HTTPException(422, "date_from must not be after date_to")


def equals_filters(table: Table, **params) -> list:
    """`column == value` for every parameter the caller actually supplied."""
    return [table.c[name] == value for name, value in params.items() if value]


def date_filters(column: Column, date_from: date | None, date_to: date | None) -> list:
    filters = []
    if date_from:
        filters.append(column >= date_from)
    if date_to:
        filters.append(column <= date_to)
    return filters


def run_query(request: Request, table: Table, filters: list, *, order: list, limit: int, offset: int) -> tuple[list[dict], int]:
    """Return one page of rows plus the total number of rows matching `filters`."""
    where = and_(*filters) if filters else None
    count_query = select(func.count()).select_from(table)
    rows_query = select(table).order_by(*order).limit(limit).offset(offset)
    if where is not None:
        count_query, rows_query = count_query.where(where), rows_query.where(where)
    with request.app.state.engine.connect() as conn:
        total = conn.execute(count_query).scalar_one()
        rows = [dict(r) for r in conn.execute(rows_query).mappings()]
    return rows, total


def fetch_one(request: Request, table: Table, key: Column, value: str, not_found: str) -> dict:
    rows, _ = run_query(request, table, [key == value], order=[key], limit=1, offset=0)
    if not rows:
        raise HTTPException(404, not_found)
    return rows[0]


def build_page(rows: list[dict], total: int, limit: int, offset: int, model,
               transform: Callable[[dict], dict] | None = None):
    data = [model.model_validate(transform(r) if transform else r) for r in rows]
    pagination = S.Pagination(limit=limit, offset=offset, total=total, has_more=offset + len(rows) < total)
    return S.Page[model](data=data, pagination=pagination)


def audit(request: Request, user: CurrentUser, rows: int, pii_unmasked: bool = False) -> None:
    write_audit(request.app.state.engine, user, request, 200, pii_unmasked=pii_unmasked, rows=rows)
