"""Curated datasets: customers, accounts, transactions (core) and payments, loans (sensitive)."""

from __future__ import annotations

from datetime import date

from fastapi import APIRouter, Depends, HTTPException, Request
from sqlalchemy import select

from lakehouse.api import schemas as S
from lakehouse.api.common import (
    LimitQ,
    OffsetQ,
    StatusQ,
    audit,
    build_page,
    check_date_order,
    check_id,
    date_filters,
    equals_filters,
    fetch_one,
    run_query,
)
from lakehouse.api.masking import customer_row, payment_row
from lakehouse.api.security import CurrentUser, require
from lakehouse.serving import warehouse as wh

router = APIRouter(tags=["datasets"])
T = wh.TABLES


def newest_first(t) -> list:
    return [t.c.txn_ts.desc(), t.c.transaction_id]


@router.get("/customers", response_model=S.Page[S.CustomerOut])
def customers(request: Request, user: CurrentUser = Depends(require("data:core")), province: str | None = None,
              segment: str | None = None, kyc_status: str | None = None, limit: int = LimitQ, offset: int = OffsetQ):
    t = T["customers"]
    filters = equals_filters(t, province=province, segment=segment, kyc_status=kyc_status)
    rows, total = run_query(request, t, filters, order=[t.c.customer_id], limit=limit, offset=offset)
    reveal = user.can("pii:read")
    audit(request, user, len(rows), reveal)
    return build_page(rows, total, limit, offset, S.CustomerOut, lambda r: customer_row(r, reveal))


@router.get("/customers/{customer_id}", response_model=S.CustomerOut)
def customer(request: Request, customer_id: str, user: CurrentUser = Depends(require("data:core"))):
    t = T["customers"]
    row = fetch_one(request, t, t.c.customer_id, check_id("customer", customer_id), "Customer not found")
    reveal = user.can("pii:read")
    audit(request, user, 1, reveal)
    return S.CustomerOut.model_validate(customer_row(row, reveal))


@router.get("/accounts", response_model=S.Page[S.AccountOut])
def accounts(request: Request, user: CurrentUser = Depends(require("data:core")), customer_id: str | None = None,
             status_: str | None = StatusQ, account_type: str | None = None, limit: int = LimitQ, offset: int = OffsetQ):
    t = T["accounts"]
    filters = equals_filters(t, customer_id=customer_id, status=status_, account_type=account_type)
    rows, total = run_query(request, t, filters, order=[t.c.account_id], limit=limit, offset=offset)
    audit(request, user, len(rows))
    return build_page(rows, total, limit, offset, S.AccountOut)


@router.get("/accounts/{account_id}", response_model=S.AccountOut)
def account(request: Request, account_id: str, user: CurrentUser = Depends(require("data:core"))):
    t = T["accounts"]
    row = fetch_one(request, t, t.c.account_id, check_id("account", account_id), "Account not found")
    audit(request, user, 1)
    return S.AccountOut.model_validate(row)


@router.get("/transactions", response_model=S.Page[S.TransactionOut])
def transactions(request: Request, user: CurrentUser = Depends(require("data:core")), account_id: str | None = None,
                 status_: str | None = StatusQ, channel: str | None = None, date_from: date | None = None,
                 date_to: date | None = None, limit: int = LimitQ, offset: int = OffsetQ):
    check_date_order(date_from, date_to)
    t = T["transactions"]
    filters = equals_filters(t, account_id=account_id, status=status_, channel=channel) + date_filters(t.c.txn_date, date_from, date_to)
    rows, total = run_query(request, t, filters, order=newest_first(t), limit=limit, offset=offset)
    audit(request, user, len(rows))
    return build_page(rows, total, limit, offset, S.TransactionOut)


# Both spellings are served; only the singular form is listed in the OpenAPI docs (kept from the original API).
@router.get("/customer/{customer_id}/transactions", response_model=S.Page[S.TransactionOut])
@router.get("/customers/{customer_id}/transactions", response_model=S.Page[S.TransactionOut], include_in_schema=False)
def customer_transactions(request: Request, customer_id: str, user: CurrentUser = Depends(require("data:core")),
                          status_: str | None = StatusQ, date_from: date | None = None, date_to: date | None = None,
                          limit: int = LimitQ, offset: int = OffsetQ):
    check_id("customer", customer_id)
    check_date_order(date_from, date_to)
    customers_t, accounts_t, txn_t = T["customers"], T["accounts"], T["transactions"]
    with request.app.state.engine.connect() as conn:
        if not conn.execute(select(customers_t.c.customer_id).where(customers_t.c.customer_id == customer_id)).first():
            raise HTTPException(404, "Customer not found")
        account_ids = [r[0] for r in conn.execute(select(accounts_t.c.account_id).where(accounts_t.c.customer_id == customer_id))]
    if not account_ids:
        audit(request, user, 0)
        return build_page([], 0, limit, offset, S.TransactionOut)
    filters = [txn_t.c.account_id.in_(account_ids), *equals_filters(txn_t, status=status_), *date_filters(txn_t.c.txn_date, date_from, date_to)]
    rows, total = run_query(request, txn_t, filters, order=newest_first(txn_t), limit=limit, offset=offset)
    audit(request, user, len(rows))
    return build_page(rows, total, limit, offset, S.TransactionOut)


@router.get("/payments", response_model=S.Page[S.PaymentOut])
def payments(request: Request, user: CurrentUser = Depends(require("data:sensitive")), account_id: str | None = None,
             status_: str | None = StatusQ, limit: int = LimitQ, offset: int = OffsetQ):
    t = T["payments"]
    filters = equals_filters(t, account_id=account_id, status=status_)
    rows, total = run_query(request, t, filters, order=[t.c.payment_date.desc(), t.c.payment_id], limit=limit, offset=offset)
    reveal = user.can("pii:read")
    audit(request, user, len(rows), reveal)
    return build_page(rows, total, limit, offset, S.PaymentOut, lambda r: payment_row(r, reveal))


@router.get("/loans", response_model=S.Page[S.LoanOut])
def loans(request: Request, user: CurrentUser = Depends(require("data:sensitive")), customer_id: str | None = None,
          status_: str | None = StatusQ, loan_type: str | None = None, limit: int = LimitQ, offset: int = OffsetQ):
    t = T["loans"]
    filters = equals_filters(t, customer_id=customer_id, status=status_, loan_type=loan_type)
    rows, total = run_query(request, t, filters, order=[t.c.loan_id], limit=limit, offset=offset)
    audit(request, user, len(rows))
    return build_page(rows, total, limit, offset, S.LoanOut)
