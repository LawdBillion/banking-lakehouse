"""Ingestion: retries, pagination, watermarks, raw-zone atomicity, file change tracking."""

from __future__ import annotations

import httpx
import pytest

from conftest import NO_SLEEP, source_client
from lakehouse.ingestion.http_client import (
    InvalidResponse,
    NonRetryableHTTPError,
    RetriesExhausted,
    RetryPolicy,
    paginate,
    request_with_retry,
)
from lakehouse.ingestion.landing import RawLanding
from lakehouse.ingestion.sources import ingest_api, ingest_db_table, ingest_files
from lakehouse.ingestion.state import StateStore


def mock_client(handler) -> httpx.Client:
    return httpx.Client(transport=httpx.MockTransport(handler), base_url="http://t")


def test_retries_transient_errors_then_succeeds():
    calls = iter([503, 429, 502, 200])
    client = mock_client(lambda req: httpx.Response(next(calls), json={"ok": True}, headers={"Retry-After": "2"}))
    slept = []
    resp = request_with_retry(client, "GET", "/x", policy=RetryPolicy(max_attempts=5, sleep=slept.append))
    assert resp.status_code == 200 and len(slept) == 3
    assert slept[1] == 2.0  # Retry-After honoured on the 429 (and the 503/502 used backoff)


def test_retry_after_is_capped():
    calls = iter([429, 200])
    client = mock_client(lambda req: httpx.Response(next(calls), headers={"Retry-After": "9999"}))
    slept = []
    request_with_retry(client, "GET", "/x", policy=RetryPolicy(sleep=slept.append))
    assert slept == [60.0]


@pytest.mark.parametrize("code", [400, 401, 403, 404, 422])
def test_client_errors_are_not_retried(code):
    hits = []
    client = mock_client(lambda req: (hits.append(1), httpx.Response(code, text="nope"))[1])
    with pytest.raises(NonRetryableHTTPError) as e:
        request_with_retry(client, "GET", "/x", policy=NO_SLEEP)
    assert len(hits) == 1 and e.value.status == code


def test_gives_up_after_max_attempts():
    hits = []
    client = mock_client(lambda req: (hits.append(1), httpx.Response(503))[1])
    with pytest.raises(RetriesExhausted):
        request_with_retry(client, "GET", "/x", policy=RetryPolicy(max_attempts=4, sleep=lambda s: None))
    assert len(hits) == 4


def test_network_errors_are_retried():
    state = {"n": 0}

    def handler(req):
        state["n"] += 1
        if state["n"] < 3:
            raise httpx.ConnectError("boom")
        return httpx.Response(200, json={})

    assert request_with_retry(mock_client(handler), "GET", "/x", policy=NO_SLEEP).status_code == 200


def test_backoff_grows_and_is_bounded():
    p = RetryPolicy(base_delay=1, max_delay=8, jitter=0)
    assert [p.delay_for(a) for a in (1, 2, 3, 4, 5, 9)] == [1, 2, 4, 8, 8, 8]


def test_pagination_follows_next_page_and_retries_single_pages():
    pages = {1: ([1, 2], 2), 2: ([3, 4], 3), 3: ([5], None)}
    seen = []

    def handler(req):
        p = int(req.url.params["page"])
        seen.append(p)
        if p == 2 and seen.count(2) == 1:
            return httpx.Response(503)  # page 2 fails once, only page 2 is retried
        data, nxt = pages[p]
        return httpx.Response(200, json={"data": data, "next_page": nxt})

    out = [x for page in paginate(mock_client(handler), "/x", policy=NO_SLEEP) for x in page]
    assert out == [1, 2, 3, 4, 5] and seen == [1, 2, 2, 3]


def test_pagination_rejects_bad_shapes_and_loops():
    with pytest.raises(InvalidResponse):
        list(paginate(mock_client(lambda r: httpx.Response(200, json={"rows": []})), "/x", policy=NO_SLEEP))
    with pytest.raises(InvalidResponse):  # server keeps pointing at the same page -> would loop forever
        list(paginate(mock_client(lambda r: httpx.Response(200, json={"data": [], "next_page": 1})), "/x",
                      policy=NO_SLEEP))


def _api(env, state, landing, entity="customers", **kw):
    s, client = env
    return ingest_api(source="customer_api", entity=entity, path=f"/v1/{entity}", client=client,
                      api_key=kw.pop("api_key", s.source_api_key), state=state, landing=landing, policy=NO_SLEEP,
                      page_size=50, mode=kw.pop("mode", "incremental"))


def test_api_ingest_is_paginated_and_watermark_advances(env):
    s, _ = env
    state, landing = StateStore(s.state_path), RawLanding(s.raw_dir)
    r1 = _api(env, state, landing)
    assert r1.records > 50 and r1.http_requests >= 3  # several pages of 50
    assert r1.watermark_before is None and r1.watermark_after
    r2 = _api(env, state, landing)
    assert r2.watermark_before == r1.watermark_after and r2.records <= 2  # only the inclusive boundary row(s)


def test_wrong_api_key_fails_fast_without_moving_watermark(env):
    s, _ = env
    state, landing = StateStore(s.state_path), RawLanding(s.raw_dir)
    with pytest.raises(NonRetryableHTTPError):
        _api(env, state, landing, api_key="wrong")
    assert state.get("api.customers") is None and landing.pending("customers") == []


def test_failed_extract_leaves_no_partial_batch_and_no_watermark(env):
    s, _ = env
    flaky = source_client(s, fail_every=1)  # every request fails
    state, landing = StateStore(s.state_path), RawLanding(s.raw_dir)
    with pytest.raises(RetriesExhausted):
        ingest_api(source="x", entity="customers", path="/v1/customers", client=flaky, api_key=s.source_api_key,
                   state=state, landing=landing, policy=RetryPolicy(max_attempts=2, sleep=lambda s: None),
                   page_size=50, mode="incremental")
    assert state.get("api.customers") is None
    assert landing.pending("customers") == []
    assert not list((s.raw_dir / "customers" / "_tmp").glob("*")) if (s.raw_dir / "customers" / "_tmp").exists() else True


def test_mid_extract_failure_discards_partial_batch(env):
    """Page 1 succeeds, page 2 never does: nothing may be committed and the watermark must not move."""
    s, client = env
    state, landing = StateStore(s.state_path), RawLanding(s.raw_dir)

    def handler(req):
        if int(req.url.params.get("page", 1)) >= 2:
            return httpx.Response(503)
        inner = client.get("/v1/customers", params=dict(req.url.params), headers={"X-API-Key": s.source_api_key})
        return httpx.Response(inner.status_code, json=inner.json())  # TestClient uses httpx2; re-wrap for MockTransport

    with pytest.raises(RetriesExhausted):
        ingest_api(source="x", entity="customers", path="/v1/customers", client=mock_client(handler),
                   api_key=s.source_api_key, state=state, landing=landing,
                   policy=RetryPolicy(max_attempts=2, sleep=lambda s: None), page_size=50, mode="incremental")
    assert state.get("api.customers") is None and landing.pending("customers") == []


def test_full_mode_ignores_watermark(env):
    s, _ = env
    state, landing = StateStore(s.state_path), RawLanding(s.raw_dir)
    r1 = _api(env, state, landing)
    r2 = _api(env, state, landing, mode="full")
    assert r2.records == r1.records


def test_db_ingest_incremental(env):
    from sqlalchemy import create_engine, text
    s, _ = env
    eng = create_engine(s.core_db_url)
    state, landing = StateStore(s.state_path), RawLanding(s.raw_dir)
    kw = dict(source="core", entity="accounts", table="accounts", order_by="updated_at, account_id", engine=eng,
              state=state, landing=landing, mode="incremental")
    r1 = ingest_db_table(**kw)
    assert r1.records > 100
    assert ingest_db_table(**kw).records <= 2
    with eng.begin() as c:
        c.execute(text("UPDATE accounts SET balance = 1, updated_at = '2026-12-01T00:00:00Z' WHERE account_id = "
                       "(SELECT MIN(account_id) FROM accounts)"))
    r3 = ingest_db_table(**kw)
    # 1 changed row + the inclusive boundary row re-delivered by design (at-least-once; the merge absorbs it)
    assert r3.records == 2 and r3.watermark_after == "2026-12-01T00:00:00Z"
    assert ingest_db_table(**kw).records == 1  # now only the new boundary row


def test_db_ingest_rejects_unsafe_identifiers(env):
    from sqlalchemy import create_engine
    s, _ = env
    with pytest.raises(ValueError):
        ingest_db_table(source="c", entity="a", table="accounts; DROP TABLE accounts", order_by="updated_at",
                        engine=create_engine(s.core_db_url), state=StateStore(s.state_path),
                        landing=RawLanding(s.raw_dir), mode="incremental")


def test_file_ingest_skips_unchanged_reingests_changed_and_isolates_bad_files(env):
    s, _ = env
    state, landing = StateStore(s.state_path), RawLanding(s.raw_dir)
    kw = dict(source="pay", entity="payments", directory=s.payments_dir, pattern="payments_*.csv", fmt="csv",
              state=state, landing=landing, mode="incremental", required_columns={"payment_id", "amount"})
    r1 = ingest_files(**kw)
    assert r1.files_ingested == 30 and r1.files_skipped == 0
    r2 = ingest_files(**kw)
    assert r2.files_ingested == 0 and r2.files_skipped == 30 and r2.status == "empty"

    newest = sorted(s.payments_dir.glob("payments_*.csv"))[-1]
    newest.write_text(newest.read_text() + "P99999999,A0000001,X,6200000000,1.00,ZAR,EFT,COMPLETED,2026-11-01,2026-11-01T10:00:00Z\n")
    (s.payments_dir / "payments_bad.csv").write_text("foo,bar\n1,2\n")  # missing required columns
    r3 = ingest_files(**kw)
    assert r3.files_ingested == 1 and r3.files_skipped == 29  # changed file re-ingested
    assert any("payments_bad.csv" in e and "missing required columns" in e for e in r3.errors)
    r4 = ingest_files(**kw)  # the bad file is retried (not marked done) but does not block anything
    assert r4.files_ingested == 0 and len(r4.errors) == 1


def test_raw_batches_carry_manifest_with_checksums(env):
    import json
    s, _ = env
    state, landing = StateStore(s.state_path), RawLanding(s.raw_dir)
    _api(env, state, landing)
    batch = landing.pending("customers")[0]
    mf = json.loads((batch.path / "_manifest.json").read_text())
    assert mf["record_count"] == batch.record_count and len(mf["files"][0]["sha256"]) == 64
    assert mf["watermark_to"] and mf["entity"] == "customers"


def test_corrupt_state_file_is_never_silently_reset(env):
    s, _ = env
    st = StateStore(s.state_path)
    st.set("k", 1)
    s.state_path.write_text("{not json")
    with pytest.raises(RuntimeError, match="corrupt"):
        st.get("k")
