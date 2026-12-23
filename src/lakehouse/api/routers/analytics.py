"""Curated gold-layer analytics views."""

from __future__ import annotations

from datetime import date

from fastapi import APIRouter, Depends, Request

from lakehouse.api import schemas as S
from lakehouse.api.common import (
    LimitQ,
    OffsetQ,
    audit,
    build_page,
    check_id,
    date_filters,
    equals_filters,
    fetch_one,
    run_query,
)
from lakehouse.api.security import CurrentUser, require
from lakehouse.serving import warehouse as wh

router = APIRouter(prefix="/analytics", tags=["analytics"])
T = wh.TABLES


@router.get("/customer-360/{customer_id}", response_model=S.Customer360Out)
def customer_360(request: Request, customer_id: str, user: CurrentUser = Depends(require("data:core"))):
    t = T["customer_360"]
    row = fetch_one(request, t, t.c.customer_id, check_id("customer", customer_id), "Customer not found")
    audit(request, user, 1)
    return S.Customer360Out.model_validate(row)


@router.get("/account-summary", response_model=S.Page[S.AccountSummaryOut])
def account_summary(request: Request, user: CurrentUser = Depends(require("data:core")),
                    customer_id: str | None = None, limit: int = LimitQ, offset: int = OffsetQ):
    t = T["account_summary"]
    rows, total = run_query(request, t, equals_filters(t, customer_id=customer_id), order=[t.c.account_id],
                            limit=limit, offset=offset)
    audit(request, user, len(rows))
    return build_page(rows, total, limit, offset, S.AccountSummaryOut)


@router.get("/daily-transactions", response_model=S.Page[S.DailyTransactionsOut])
def daily_transactions(request: Request, user: CurrentUser = Depends(require("data:core")),
                       date_from: date | None = None, date_to: date | None = None, channel: str | None = None,
                       limit: int = LimitQ, offset: int = OffsetQ):
    t = T["daily_transactions"]
    filters = equals_filters(t, channel=channel) + date_filters(t.c.txn_date, date_from, date_to)
    rows, total = run_query(request, t, filters, order=[t.c.txn_date.desc(), t.c.channel], limit=limit, offset=offset)
    audit(request, user, len(rows))
    return build_page(rows, total, limit, offset, S.DailyTransactionsOut)
