"""End-to-end pipeline behaviour: exact incremental accounting, idempotency, crash recovery, late parents."""

from __future__ import annotations

import httpx
import pandas as pd
import pytest

from conftest import NO_SLEEP, copy_sources, source_client
from lakehouse import pipeline as pipeline_mod
from lakehouse.ingestion.http_client import RetryPolicy
from lakehouse.ingestion.landing import RawLanding
from lakehouse.pipeline import run_pipeline
from lakehouse.serving import warehouse
from lakehouse.sim.generate import advance_day
from lakehouse.transform.delta_store import DeltaStore
from lakehouse.transform.schemas import GOLD, QUARANTINE, SILVER
from lakehouse.transform.silver import process_entity

LINEAGE = ["row_hash", "_run_id", "_lake_updated_at", "_batch_id"]


def by_entity(run, stage="silver"):
    return {r["entity"]: r for r in run[stage]}


def counts(s):
    return warehouse.table_counts(warehouse.make_engine(s.warehouse_url))


def test_day1_accounting_identity_and_reconciliation(env):
    s, client = env
    run = run_pipeline(s, http_client=client, retry_policy=NO_SLEEP)
    assert run["status"] == "success"
    for e, r in by_entity(run).items():
        # nothing is silently lost: every input row is loaded, rejected, quarantined as an orphan, or a duplicate
        assert r["rows_in"] == r["rows_clean"] + r["rows_rejected"] + r["orphans_quarantined"] + r["duplicates_removed"], e
        assert r["inserted"] == r["rows_clean"] and r["updated"] == 0
    store = DeltaStore(s.lake_dir / "delta")
    c = counts(s)
    for name in ("customers", "accounts", "transactions", "payments", "loans"):
        assert c[name] == store.count(SILVER[name]) == by_entity(run)[name]["inserted"]
    for name in ("customer_360", "account_summary", "daily_transactions"):
        assert c[name] == store.count(GOLD[name])
    q = store.read(QUARANTINE)
    assert len(q) == sum(r["rows_rejected"] + r["orphans_quarantined"] for r in run["silver"])
    assert set(q["reason"]) >= {"invalid_amount", "orphan_account"}


def test_rerun_without_source_changes_is_a_noop(env):
    s, client = env
    run_pipeline(s, http_client=client, retry_policy=NO_SLEEP)
    before = counts(s)
    v_before = {n: DeltaStore(s.lake_dir / "delta").version(sp) for n, sp in SILVER.items()}
    run = run_pipeline(s, http_client=client, retry_policy=NO_SLEEP)
    assert run["status"] == "success"
    for r in run["silver"]:
        assert r["inserted"] == 0 and r["updated"] == 0 and r["rows_rejected"] == 0
    assert run["gold"]["customers_recomputed"] == 0 and all(x["rows_loaded"] == 0 for x in run["serving"])
    assert counts(s) == before
    assert {n: DeltaStore(s.lake_dir / "delta").version(sp) for n, sp in SILVER.items()} == v_before  # no new versions


def test_day2_changes_are_processed_exactly(env):
    s, client = env
    run_pipeline(s, http_client=client, retry_policy=NO_SLEEP)
    base = counts(s)
    injected = advance_day(s)
    run = run_pipeline(s, http_client=client, retry_policy=NO_SLEEP)
    sv = by_entity(run)
    assert (sv["customers"]["inserted"], sv["customers"]["updated"]) == (injected["customers_new"], injected["customers_updated"])
    assert (sv["accounts"]["inserted"], sv["accounts"]["updated"]) == (injected["accounts_new"], injected["accounts_updated"])
    assert (sv["transactions"]["inserted"], sv["transactions"]["updated"]) == (injected["transactions_new"], injected["transactions_updated"])
    assert (sv["payments"]["inserted"], sv["payments"]["updated"]) == (injected["payments_new"], injected["payments_updated"])
    assert (sv["loans"]["inserted"], sv["loans"]["updated"]) == (injected["loans_new"], injected["loans_updated"])
    assert sv["transactions"]["rows_rejected"] == injected["transactions_bad_injected"]["invalid_amount"]
    # orphans from day 1 (bad account ids) are replayed every run and, still having no parent, re-quarantined
    assert sv["transactions"]["orphans_quarantined"] == (
        sv["transactions"]["orphans_replayed"] + injected["transactions_bad_injected"]["orphan_account"])
    # no-op "touches" at the source were seen but not treated as changes
    assert sv["customers"]["unchanged"] >= injected["customers_noop_touched"]
    now = counts(s)
    assert now["customers"] - base["customers"] == injected["customers_new"]
    assert now["transactions"] - base["transactions"] == injected["transactions_new"]
    # serving load moved only the delta, not the whole table
    served = {x["table"]: x["rows_loaded"] for x in run["serving"]}
    assert served["transactions"] == injected["transactions_new"] + injected["transactions_updated"]
    assert served["customers"] == injected["customers_new"] + injected["customers_updated"]
    # gold recomputed a subset, not everything
    assert 0 < run["gold"]["customers_recomputed"] < now["customers"]


def _gold_frames(s):
    store = DeltaStore(s.lake_dir / "delta")
    out = {}
    for name, spec in GOLD.items():
        df = store.read(spec).drop(columns=LINEAGE, errors="ignore")
        out[name] = df.sort_values(list(spec.key)).reset_index(drop=True)
    return out


def test_incremental_gold_equals_full_recompute(env, tmp_path):
    """The key correctness property: building gold incrementally over two days gives EXACTLY what a
    from-scratch full rebuild of the same source data gives."""
    s, client = env
    run_pipeline(s, http_client=client, retry_policy=NO_SLEEP)
    advance_day(s)
    run_pipeline(s, http_client=client, retry_policy=NO_SLEEP)
    advance_day(s)
    run_pipeline(s, http_client=client, retry_policy=NO_SLEEP)

    fresh = copy_sources(s, tmp_path / "fresh")
    assert run_pipeline(fresh, mode="full", http_client=source_client(fresh), retry_policy=NO_SLEEP)["status"] == "success"
    inc, full = _gold_frames(s), _gold_frames(fresh)
    for name in GOLD:
        pd.testing.assert_frame_equal(inc[name], full[name], check_dtype=False, obj=f"gold.{name}")
    # ...and the same holds for silver. One deliberate exception: silver.updated_at means "last MEANINGFUL change",
    # because pure source touches (timestamp moves, values identical) are suppressed by hash-based change
    # detection. So it may lag a full rebuild, but must never be ahead of it.
    for name, spec in SILVER.items():
        a = DeltaStore(s.lake_dir / "delta").read(spec).drop(columns=LINEAGE, errors="ignore").sort_values(list(spec.key)).reset_index(drop=True)
        b = DeltaStore(fresh.lake_dir / "delta").read(spec).drop(columns=LINEAGE, errors="ignore").sort_values(list(spec.key)).reset_index(drop=True)
        assert (a.pop("updated_at") <= b.pop("updated_at")).all(), f"silver.{name} updated_at ahead of source"
        pd.testing.assert_frame_equal(a, b, check_dtype=False, obj=f"silver.{name}")


def test_gold_numbers_are_independently_correct(env):
    """Recompute a customer's figures straight from silver with plain Decimal arithmetic."""
    s, client = env
    run_pipeline(s, http_client=client, retry_policy=NO_SLEEP)
    store = DeltaStore(s.lake_dir / "delta")
    txn, acc, c360 = store.read(SILVER["transactions"]), store.read(SILVER["accounts"]), store.read(GOLD["customer_360"])
    cid = c360.sort_values("lifetime_txn_count").iloc[-1]["customer_id"]
    accts = acc[acc["customer_id"] == cid]["account_id"]
    posted = txn[txn["account_id"].isin(accts) & (txn["status"] == "POSTED")]
    row = c360[c360["customer_id"] == cid].iloc[0]
    assert row["lifetime_txn_count"] == len(posted)
    assert row["lifetime_debits"] == sum(posted[posted["txn_type"] == "DEBIT"]["amount"])
    assert row["lifetime_credits"] == sum(posted[posted["txn_type"] == "CREDIT"]["amount"])
    zar_open = acc[(acc["customer_id"] == cid) & (acc["status"] != "CLOSED") & (acc["currency"] == "ZAR")]["balance"].dropna()
    assert row["total_balance_zar"] == sum(zar_open)


def test_crash_in_gold_leaves_watermarks_and_recovers(env, tmp_path, monkeypatch):
    s, client = env
    real = pipeline_mod.build_gold
    monkeypatch.setattr(pipeline_mod, "build_gold", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom")))
    bad = run_pipeline(s, http_client=client, retry_policy=NO_SLEEP)
    assert bad["status"] == "failed" and "boom" in bad["errors"][0]
    from lakehouse.ingestion.state import StateStore
    st = StateStore(s.state_path)
    assert st.get("gold.watermark") is None and st.get("serve.customers") is None
    assert counts(s)["customers"] == 0  # nothing half-published to the serving DB

    monkeypatch.setattr(pipeline_mod, "build_gold", real)
    ok = run_pipeline(s, http_client=client, retry_policy=NO_SLEEP)
    assert ok["status"] == "success"
    ctrl = copy_sources(s, tmp_path / "ctrl")  # an uninterrupted run over the same sources
    run_pipeline(ctrl, http_client=source_client(ctrl), retry_policy=NO_SLEEP)
    assert counts(s) == counts(ctrl)


def test_reprocessing_a_batch_is_idempotent(env):
    s, client = env
    run_pipeline(s, http_client=client, retry_policy=NO_SLEEP)
    store, landing = DeltaStore(s.lake_dir / "delta"), RawLanding(s.raw_dir)
    q_before, silver_before = len(store.read(QUARANTINE)), store.count(SILVER["transactions"])
    for marker in (s.raw_dir / "transactions").glob("*/*/_PROCESSED"):
        marker.unlink()  # simulate "crashed before marking processed"
    r = process_entity("transactions", landing=landing, store=store, run_id="replay", stamp=pd.Timestamp.now(tz="UTC"))
    assert r["inserted"] == 0 and r["updated"] == 0
    assert len(store.read(QUARANTINE)) == q_before and store.count(SILVER["transactions"]) == silver_before


class _CustomersDown:
    """Wraps a healthy client but makes the customer endpoint return 503."""

    def __init__(self, inner):
        self.inner = inner

    def request(self, method, url, **kw):
        if "/v1/customers" in url:
            return httpx.Response(503, request=httpx.Request(method, url))
        return self.inner.request(method, url, **kw)


def test_failed_source_is_isolated_and_late_parents_are_replayed(env, tmp_path):
    s, client = env
    run1 = run_pipeline(s, http_client=_CustomersDown(client), retry_policy=RetryPolicy(max_attempts=2, sleep=lambda x: None))
    assert run1["status"] == "partial" and any("customers" in e for e in run1["errors"])
    ing = {r["entity"]: r for r in run1["ingestion"]}
    assert ing["customers"]["status"] == "failed" and ing["accounts"]["status"] == "ok" and ing["payments"]["status"] == "ok"
    assert by_entity(run1)["accounts"]["orphans_quarantined"] > 0 and by_entity(run1)["accounts"]["inserted"] == 0

    run2 = run_pipeline(s, http_client=client, retry_policy=NO_SLEEP)  # customer API is back
    assert run2["status"] == "success"
    assert by_entity(run2)["accounts"]["orphans_replayed"] > 0
    # end state is identical to a pipeline that never saw an outage
    ctrl = copy_sources(s, tmp_path / "ctrl")
    run_pipeline(ctrl, http_client=source_client(ctrl), retry_policy=NO_SLEEP)
    assert counts(s) == counts(ctrl)
    q = DeltaStore(s.lake_dir / "delta").read(QUARANTINE)
    qc = DeltaStore(ctrl.lake_dir / "delta").read(QUARANTINE)
    assert sorted(q["reason"]) == sorted(qc["reason"])  # only genuine bad rows remain quarantined


def test_survives_flaky_source_api(env):
    s, _ = env
    flaky = source_client(s, fail_every=5, rate_limit_every=7)
    run = run_pipeline(s, http_client=flaky, retry_policy=NO_SLEEP)
    assert run["status"] == "success"
    ing = {r["entity"]: r for r in run["ingestion"]}
    assert ing["transactions"]["http_retries"] > 5
    clean = copy_sources(s, s.data_dir.parent / "clean")
    assert counts(s)["transactions"] == (run_pipeline(clean, http_client=source_client(clean), retry_policy=NO_SLEEP)
                                         and counts(clean)["transactions"])


def test_full_mode_rebuild_changes_nothing(env):
    s, client = env
    run_pipeline(s, http_client=client, retry_policy=NO_SLEEP)
    before = counts(s)
    run = run_pipeline(s, mode="full", http_client=client, retry_policy=NO_SLEEP)
    assert run["status"] == "success" and counts(s) == before
    assert all(r["inserted"] == 0 and r["updated"] == 0 for r in run["silver"])


def test_run_history_is_recorded(env):
    s, client = env
    run = run_pipeline(s, http_client=client, retry_policy=NO_SLEEP)
    eng = warehouse.make_engine(s.warehouse_url)
    with eng.connect() as c:
        row = c.execute(warehouse.runs_table.select()).mappings().one()
    assert row["run_id"] == run["run_id"] and row["status"] == "success"
    assert (s.state_path.parent / "runs" / f"{run['run_id']}.json").exists()


def test_invalid_mode_rejected(env):
    s, client = env
    with pytest.raises(ValueError):
        run_pipeline(s, mode="sideways", http_client=client)


def test_fresh_checkout_with_no_data_directory_works(tmp_path):
    """Regression: `lakehouse demo` on a brand-new clone failed because data/ did not exist yet."""
    from conftest import make_settings
    from lakehouse.cli import reset_workspace
    s = make_settings(tmp_path / "does" / "not" / "exist")
    assert not s.data_dir.exists() or not any(s.data_dir.iterdir())
    import shutil
    shutil.rmtree(tmp_path / "does", ignore_errors=True)
    reset_workspace(s)  # must not raise
    eng = warehouse.make_engine(s.warehouse_url)
    warehouse.init_schema(eng)
    assert warehouse.ping(eng)
