from __future__ import annotations

import shutil
from dataclasses import replace
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from lakehouse.config import Settings, get_settings
from lakehouse.ingestion.http_client import RetryPolicy
from lakehouse.sim.generate import generate_sources
from lakehouse.sim.mock_api import create_app as create_source_api

N_CUSTOMERS = 120
NO_SLEEP = RetryPolicy(max_attempts=5, sleep=lambda s: None)


def make_settings(root: Path, warehouse_url: str | None = None) -> Settings:
    root.mkdir(parents=True, exist_ok=True)
    return replace(get_settings(), data_dir=root, warehouse_url=warehouse_url or f"sqlite:///{root}/warehouse.db",
                   core_db_url=f"sqlite:///{root}/source/core_banking.db", app_env="test")


def source_client(s: Settings, **faults) -> TestClient:
    return TestClient(create_source_api(s.api_store_path, s.source_api_key, **faults))


@pytest.fixture()
def env(tmp_path):
    """Fresh settings + generated SYNTHETIC source systems + a healthy source API client."""
    s = make_settings(tmp_path / "data")
    generate_sources(s, n_customers=N_CUSTOMERS, seed=11)
    return s, source_client(s)


@pytest.fixture(scope="module")
def served(tmp_path_factory):
    """A module-scoped, fully-populated warehouse (day 1 + day 2) for read-only API tests."""
    from lakehouse.pipeline import run_pipeline
    from lakehouse.sim.generate import advance_day
    s = make_settings(tmp_path_factory.mktemp("served") / "data")
    generate_sources(s, n_customers=N_CUSTOMERS, seed=5)
    client = source_client(s)
    assert run_pipeline(s, http_client=client, retry_policy=NO_SLEEP)["status"] == "success"
    advance_day(s)
    assert run_pipeline(s, http_client=client, retry_policy=NO_SLEEP)["status"] == "success"
    return s


def copy_sources(src: Settings, dst_root: Path) -> Settings:
    dst = make_settings(dst_root)
    shutil.copytree(src.source_dir, dst.source_dir)
    return dst
