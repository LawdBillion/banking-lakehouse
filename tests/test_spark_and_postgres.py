"""Engine parity (PySpark vs pandas) and the PostgreSQL serving path.

Both are opt-in because they need extra infrastructure:
  * Spark:     needs Java 17+ and pyspark (skipped automatically when missing)
  * PostgreSQL: set TEST_POSTGRES_URL=postgresql+psycopg2://user@host:port/dbname (an EMPTY, disposable database)
"""

from __future__ import annotations

import json
import os
import shutil

import pandas as pd
import pytest

from conftest import NO_SLEEP, make_settings, source_client
from lakehouse.ingestion.landing import Batch, RawLanding
from lakehouse.pipeline import run_pipeline
from lakehouse.serving import warehouse
from lakehouse.sim.generate import advance_day, generate_sources
from lakehouse.transform.cleaning import clean_transactions

HAS_SPARK = shutil.which("java") is not None
try:
    import pyspark  # noqa: F401
except ImportError:
    HAS_SPARK = False


@pytest.mark.spark
@pytest.mark.skipif(not HAS_SPARK, reason="Java/PySpark not installed")
def test_spark_and_pandas_transaction_cleaning_are_identical(env):
    from lakehouse.transform.spark_jobs import clean_transactions_spark
    s, client = env
    run_pipeline(s, http_client=client, retry_policy=NO_SLEEP)
    advance_day(s)
    run_pipeline(s, http_client=client, retry_policy=NO_SLEEP)
    landing = RawLanding(s.raw_dir)
    batches = [Batch("transactions", mf.parent, json.loads(mf.read_text()))
               for mf in sorted((s.raw_dir / "transactions").glob("ingest_date=*/batch_id=*/_manifest.json"))]
    pdres = clean_transactions(pd.concat([landing.load_frame(b) for b in batches], ignore_index=True))
    spres = clean_transactions_spark(batches)

    for k in ("rows_in", "rows_clean", "rows_rejected", "duplicates_removed", "rejected_by_reason"):
        assert pdres.stats[k] == spres.stats[k], k
    cols = ["transaction_id", "account_id", "txn_ts", "txn_date", "amount", "txn_type", "signed_amount", "currency",
            "channel", "merchant", "status", "updated_at"]
    a = pdres.clean[cols].sort_values("transaction_id").reset_index(drop=True)
    b = spres.clean[cols].sort_values("transaction_id").reset_index(drop=True)
    pd.testing.assert_frame_equal(a.astype(object).where(a.notna(), None), b.astype(object).where(b.notna(), None),
                                  check_dtype=False)


@pytest.mark.spark
@pytest.mark.skipif(not HAS_SPARK, reason="Java/PySpark not installed")
def test_pipeline_runs_with_spark_engine_and_matches_pandas(env, tmp_path):
    s, client = env
    r = run_pipeline(s, http_client=client, retry_policy=NO_SLEEP, engine="spark")
    assert r["status"] == "success" and {x["entity"]: x["engine"] for x in r["silver"]}["transactions"] == "spark"
    from conftest import copy_sources
    ctrl = copy_sources(s, tmp_path / "ctrl")
    run_pipeline(ctrl, http_client=source_client(ctrl), retry_policy=NO_SLEEP, engine="pandas")
    eng = lambda x: warehouse.table_counts(warehouse.make_engine(x.warehouse_url))
    assert eng(s) == eng(ctrl)


PG = os.environ.get("TEST_POSTGRES_URL")


@pytest.mark.skipif(not PG, reason="TEST_POSTGRES_URL not set")
def test_full_pipeline_and_api_on_postgres(tmp_path):
    from fastapi.testclient import TestClient

    from lakehouse.api.main import create_app
    s = make_settings(tmp_path / "data", warehouse_url=PG)
    engine = warehouse.make_engine(PG)
    warehouse.metadata.drop_all(engine)
    generate_sources(s, n_customers=100, seed=3)
    client = source_client(s)
    assert run_pipeline(s, http_client=client, retry_policy=NO_SLEEP)["status"] == "success"
    advance_day(s)
    r2 = run_pipeline(s, http_client=client, retry_policy=NO_SLEEP)
    assert r2["status"] == "success"  # exercises ON CONFLICT upserts against real PostgreSQL
    counts = warehouse.table_counts(engine)
    assert counts["customers"] > 100 and counts["transactions"] > 1000
    with TestClient(create_app(s)) as api:
        tok = api.post("/auth/token", data={"username": "auditor", "password": s.demo_password}).json()["access_token"]
        h = {"Authorization": f"Bearer {tok}"}
        page = api.get("/transactions?limit=5", headers=h).json()
        assert page["pagination"]["total"] == counts["transactions"] and page["data"][0]["amount"].count(".") == 1
        assert api.get("/customer/C000001/transactions?limit=3", headers=h).status_code == 200
        assert api.get("/audit/log?limit=5", headers=h).json()["pagination"]["total"] >= 2
    warehouse.metadata.drop_all(engine)


def test_spark_still_runs_when_orphans_are_replayed(env):
    pytest.importorskip("pyspark")
    s, client = env
    run_pipeline(s, http_client=client, retry_policy=NO_SLEEP, engine="spark")
    advance_day(s)
    run = run_pipeline(s, http_client=client, retry_policy=NO_SLEEP, engine="spark")
    txn = next(r for r in run["silver"] if r["entity"] == "transactions")
    assert run["status"] == "success"
    assert txn["orphans_replayed"] > 0 and txn["engine"] == "spark"
    assert txn["rows_in"] == (txn["rows_clean"] + txn["rows_rejected"]
                              + txn["orphans_quarantined"] + txn["duplicates_removed"])
