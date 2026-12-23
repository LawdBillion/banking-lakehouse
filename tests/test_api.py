"""Provisioning API: authentication, RBAC matrix, PII masking, validation, pagination, audit."""

from __future__ import annotations

import base64
import json

import jwt
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import update

from lakehouse.api.main import create_app
from lakehouse.api.masking import mask_account_no, mask_dob, mask_email, mask_phone
from lakehouse.api.security import ALGORITHM, create_token
from lakehouse.serving import warehouse as wh

ROLES = ["analyst", "data_engineer", "auditor", "admin"]


@pytest.fixture(scope="module")
def client(served):
    with TestClient(create_app(served)) as c:
        c.settings = served
        yield c


def headers(client, role="analyst"):
    r = client.post("/auth/token", data={"username": role, "password": client.settings.demo_password})
    assert r.status_code == 200, r.text
    return {"Authorization": f"Bearer {r.json()['access_token']}"}


@pytest.fixture(scope="module")
def H(client):
    return {r: headers(client, r) for r in ROLES}


# ------------------------------------------------------------------ authentication
def test_login_bad_credentials_and_unknown_user_look_identical(client):
    a = client.post("/auth/token", data={"username": "analyst", "password": "wrong"})
    b = client.post("/auth/token", data={"username": "nobody", "password": "wrong"})
    assert a.status_code == b.status_code == 401 and a.json() == b.json()


def test_protected_endpoints_require_token(client):
    for path in ("/customers", "/accounts", "/transactions", "/payments", "/loans", "/customer/C000001/transactions",
                 "/ops/pipeline-runs", "/audit/log", "/auth/me", "/analytics/daily-transactions"):
        assert client.get(path).status_code == 401, path
    assert client.get("/health").status_code == 200 and client.get("/ready").status_code == 200


def test_tampered_expired_and_alg_none_tokens_rejected(client):
    s = client.settings
    good = create_token("admin", "admin", s.jwt_secret, 5)[0]
    expired = create_token("admin", "admin", s.jwt_secret, -1)[0]
    forged = jwt.encode({"sub": "admin", "role": "admin", "exp": 4102444800}, "attacker-secret", algorithm=ALGORITHM)
    b64 = lambda d: base64.urlsafe_b64encode(json.dumps(d).encode()).rstrip(b"=").decode()
    alg_none = f"{b64({'alg': 'none', 'typ': 'JWT'})}.{b64({'sub': 'admin', 'exp': 4102444800})}."
    no_exp = jwt.encode({"sub": "admin"}, s.jwt_secret, algorithm=ALGORITHM)
    assert client.get("/customers?limit=1", headers={"Authorization": f"Bearer {good}"}).status_code == 200
    for bad in (expired, forged, alg_none, no_exp, "garbage", ""):
        assert client.get("/customers?limit=1", headers={"Authorization": f"Bearer {bad}"}).status_code == 401, bad[:20]


def test_role_in_token_is_ignored_database_decides(client):
    token = create_token("analyst", "admin", client.settings.jwt_secret, 5)[0]  # claims admin, is analyst
    r = client.get("/auth/me", headers={"Authorization": f"Bearer {token}"}).json()
    assert r["role"] == "analyst"
    assert client.get("/audit/log", headers={"Authorization": f"Bearer {token}"}).status_code == 403


def test_disabling_user_or_changing_role_takes_effect_immediately(client):
    h = headers(client, "analyst")
    assert client.get("/customers?limit=1", headers=h).status_code == 200
    eng = client.app.state.engine
    try:
        with eng.begin() as c:
            c.execute(update(wh.users_table).where(wh.users_table.c.username == "analyst").values(role="auditor"))
        assert client.get("/payments?limit=1", headers=h).status_code == 200  # promoted -> new permission at once
        with eng.begin() as c:
            c.execute(update(wh.users_table).where(wh.users_table.c.username == "analyst").values(disabled=True))
        assert client.get("/customers?limit=1", headers=h).status_code == 401
        assert client.post("/auth/token", data={"username": "analyst", "password": client.settings.demo_password}).status_code == 401
    finally:
        with eng.begin() as c:
            c.execute(update(wh.users_table).where(wh.users_table.c.username == "analyst").values(role="analyst", disabled=False))


def test_login_throttle_blocks_after_repeated_failures(served):
    with TestClient(create_app(served)) as c:
        for _ in range(5):
            assert c.post("/auth/token", data={"username": "auditor", "password": "bad"}).status_code == 401
        r = c.post("/auth/token", data={"username": "auditor", "password": served.demo_password})
        assert r.status_code == 429  # even the right password is refused while locked out


# ------------------------------------------------------------------ RBAC matrix
ACCESS = {  # endpoint -> roles allowed
    "/customers": ROLES, "/accounts": ROLES, "/transactions": ROLES, "/analytics/account-summary": ROLES,
    "/analytics/daily-transactions": ROLES, "/payments": ["data_engineer", "auditor", "admin"],
    "/loans": ["data_engineer", "auditor", "admin"], "/ops/pipeline-runs": ["data_engineer", "admin"],
    "/audit/log": ["auditor", "admin"],
}


@pytest.mark.parametrize("path", sorted(ACCESS))
def test_rbac_matrix(client, H, path):
    for role in ROLES:
        code = client.get(f"{path}?limit=1", headers=H[role]).status_code
        assert code == (200 if role in ACCESS[path] else 403), f"{role} {path} -> {code}"


# ------------------------------------------------------------------ PII masking
def test_pii_masked_for_non_pii_roles_and_clear_for_auditor(client, H):
    masked = client.get("/customers?limit=50", headers=H["analyst"]).json()["data"]
    clear = client.get("/customers?limit=50", headers=H["auditor"]).json()["data"]
    assert len(masked) == len(clear) == 50
    for m, c in zip(masked, clear):
        assert m["customer_id"] == c["customer_id"]
        if c["email"]:
            assert "***@" in m["email"] and m["email"] != c["email"] and m["email"].split("@")[1] == c["email"].split("@")[1]
        if c["phone"]:
            assert "*" in m["phone"] and m["phone"][-3:] == c["phone"][-3:]
        if c["date_of_birth"]:
            assert m["date_of_birth"].endswith("-**-**") and m["date_of_birth"][:4] == c["date_of_birth"][:4]
    for role in ("analyst", "data_engineer"):  # single-record endpoint masks too
        one = client.get("/customers/C000001", headers=H[role]).json()
        assert one["email"] is None or "***@" in one["email"]
    assert "@" in client.get("/customers/C000001", headers=H["admin"]).json()["email"]
    pay_m = client.get("/payments?limit=20", headers=H["data_engineer"]).json()["data"]
    pay_c = client.get("/payments?limit=20", headers=H["auditor"]).json()["data"]
    for m, c in zip(pay_m, pay_c):
        if c["beneficiary_account"]:
            assert m["beneficiary_account"].startswith("*") and m["beneficiary_account"][-4:] == c["beneficiary_account"][-4:]


def test_masking_helpers():
    assert mask_email("thabo@example.com") == "t***@example.com" and mask_email(None) is None
    assert mask_phone("+27825550123") == "+27******123" and mask_phone(None) is None
    assert mask_account_no("6212345678") == "******5678" and mask_account_no("12") == "12"
    import datetime
    assert mask_dob(datetime.date(1990, 4, 15)) == "1990-**-**"


# ------------------------------------------------------------------ data + validation
def test_money_is_decimal_string_and_timestamps_are_utc(client, H):
    t = client.get("/transactions?limit=1", headers=H["analyst"]).json()["data"][0]
    assert isinstance(t["amount"], str) and t["amount"].count(".") == 1 and len(t["amount"].split(".")[1]) == 2
    assert t["txn_ts"].endswith("Z")


def test_pagination_is_consistent_and_complete(client, H):
    first = client.get("/accounts?limit=40&offset=0", headers=H["analyst"]).json()
    total = first["pagination"]["total"]
    seen, offset = [], 0
    while True:
        page = client.get(f"/accounts?limit=40&offset={offset}", headers=H["analyst"]).json()
        seen += [a["account_id"] for a in page["data"]]
        if not page["pagination"]["has_more"]:
            break
        offset += 40
    assert len(seen) == len(set(seen)) == total  # no gaps, no repeats


def test_filters_and_ordering(client, H):
    d = client.get("/transactions?limit=100&status=POSTED&channel=POS", headers=H["analyst"]).json()["data"]
    assert d and all(x["status"] == "POSTED" and x["channel"] == "POS" for x in d)
    ts = [x["txn_ts"] for x in d]
    assert ts == sorted(ts, reverse=True)
    rng = client.get("/transactions?limit=100&date_from=2026-11-01&date_to=2026-11-01", headers=H["analyst"]).json()["data"]
    assert rng and all(x["txn_date"] == "2026-11-01" for x in rng)
    p = client.get("/loans?limit=100&status=ACTIVE&loan_type=HOME", headers=H["data_engineer"]).json()["data"]
    assert all(x["status"] == "ACTIVE" and x["loan_type"] == "HOME" for x in p)


def test_customer_transactions_endpoint_matches_account_ownership(client, H):
    cust = client.get("/customers?limit=1", headers=H["analyst"]).json()["data"][0]["customer_id"]
    accts = {a["account_id"] for a in client.get(f"/accounts?customer_id={cust}", headers=H["analyst"]).json()["data"]}
    r = client.get(f"/customer/{cust}/transactions?limit=1000", headers=H["analyst"]).json()
    assert r["data"] and {t["account_id"] for t in r["data"]} <= accts
    other = client.get("/customers?limit=1&offset=5", headers=H["analyst"]).json()["data"][0]["customer_id"]
    mine = client.get(f"/transactions?account_id={next(iter(accts))}&limit=1", headers=H["analyst"]).json()["pagination"]["total"]
    assert mine <= r["pagination"]["total"] and other != cust
    assert client.get("/customer/C999999/transactions", headers=H["analyst"]).status_code == 404


def test_customer_360_matches_underlying_rows(client, H):
    cid = "C000001"
    c360 = client.get(f"/analytics/customer-360/{cid}", headers=H["analyst"]).json()
    accts = client.get(f"/accounts?customer_id={cid}", headers=H["analyst"]).json()["data"]
    assert c360["accounts_total"] == len(accts)
    from decimal import Decimal
    open_zar = sum(Decimal(a["balance"]) for a in accts if a["status"] != "CLOSED" and a["currency"] == "ZAR" and a["balance"])
    assert Decimal(c360["total_balance_zar"]) == open_zar


@pytest.mark.parametrize("path,code", [
    ("/customers?limit=0", 422), ("/customers?limit=1001", 422), ("/customers?offset=-1", 422),
    ("/customers?limit=abc", 422), ("/customers/C12", 422), ("/customers/'; DROP TABLE customers;--", 422),
    ("/customers/C999999", 404), ("/accounts/A12", 422), ("/accounts/A0000000", 404), ("/accounts/A9999999", 404),
    ("/transactions?date_from=2026-12-01&date_to=2026-01-01", 422), ("/transactions?date_from=notadate", 422),
    ("/customer/not-an-id/transactions", 422), ("/analytics/customer-360/C999999", 404),
])
def test_input_validation(client, H, path, code):
    assert client.get(path, headers=H["admin"]).status_code == code


def test_sql_injection_in_filters_is_inert(client, H):
    n = client.get("/customers?limit=1", headers=H["analyst"]).json()["pagination"]["total"]
    r = client.get("/customers", params={"province": "Gauteng' OR '1'='1", "limit": 5}, headers=H["analyst"])
    assert r.status_code == 200 and r.json()["pagination"]["total"] == 0  # treated as a literal value
    assert client.get("/customers?limit=1", headers=H["analyst"]).json()["pagination"]["total"] == n


def test_ops_pipeline_runs(client, H):
    runs = client.get("/ops/pipeline-runs", headers=H["data_engineer"]).json()
    assert runs["pagination"]["total"] >= 2 and runs["data"][0]["status"] == "success"


# ------------------------------------------------------------------ audit trail
def test_audit_log_records_access_denials_and_pii_exposure(client, H):
    client.get("/payments?limit=1", headers=H["analyst"])               # denied
    client.get("/customers?limit=3", headers=H["auditor"])              # PII exposed
    client.get("/customers?limit=3", headers=H["analyst"])              # PII masked
    log = client.get("/audit/log?limit=200", headers=H["auditor"]).json()["data"]
    denied = [e for e in log if e["username"] == "analyst" and e["path"] == "/payments" and e["status_code"] == 403]
    exposed = [e for e in log if e["username"] == "auditor" and e["path"] == "/customers" and e["pii_unmasked"]]
    masked = [e for e in log if e["username"] == "analyst" and e["path"] == "/customers" and e["pii_unmasked"] is False]
    assert denied and exposed and masked
    assert exposed[0]["rows_returned"] == 3
    assert client.get("/audit/log?username=analyst&limit=50", headers=H["auditor"]).json()["data"]


def test_openapi_documents_the_required_endpoints(client):
    paths = client.get("/openapi.json").json()["paths"]
    for p in ("/customers", "/transactions", "/accounts", "/customer/{customer_id}/transactions"):
        assert p in paths


def test_production_refuses_dev_secrets(served):
    from dataclasses import replace
    with pytest.raises(RuntimeError, match="Unsafe production configuration"):
        create_app(replace(served, app_env="production"))
    ok = replace(served, app_env="production", jwt_secret="x" * 40, demo_password="y" * 20, source_api_key="z" * 20)
    create_app(ok)  # explicit secrets: accepted
