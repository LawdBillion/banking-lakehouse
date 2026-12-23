"""Orphan retry limit, and which engine a run records."""

from conftest import NO_SLEEP
from lakehouse.ingestion.landing import RawLanding
from lakehouse.transform.delta_store import DeltaStore
from lakehouse.transform.schemas import QUARANTINE
from lakehouse.transform.silver import ENTITY_ORDER, process_entity


def test_orphans_stop_being_replayed_after_the_limit(env):
    from lakehouse.pipeline import run_pipeline

    s, client = env
    run_pipeline(s, http_client=client, retry_policy=NO_SLEEP)
    store, landing = DeltaStore(s.lake_dir / "delta"), RawLanding(s.raw_dir)

    def replay_all(n):
        return [process_entity(e, landing=landing, store=store, run_id=f"r{n}", stamp=stamp(), max_orphan_retries=2)
                for e in ENTITY_ORDER]

    def orphan_rows():
        q = store.read(QUARANTINE, columns=["reason"])
        return q[q["reason"].str.startswith("orphan_")]["reason"]

    before = len(orphan_rows())
    assert before > 0
    first, second, third = replay_all(1), replay_all(2), replay_all(3)
    assert sum(r["orphans_replayed"] for r in first) == before
    assert sum(r["orphans_replayed"] for r in second) == before
    assert sum(r["orphans_replayed"] for r in third) == 0
    assert len(orphan_rows()) == before  # kept, not deleted or duplicated
    assert orphan_rows().str.endswith("_expired").all()


def stamp():
    import pandas as pd

    return pd.Timestamp.now(tz="UTC")
