"""Command line entry point:  lakehouse <command>   (python -m lakehouse.cli <command>)

  generate       create the simulated source systems (SYNTHETIC data)
  advance-day    apply one more day of source-system changes
  source-api     serve the simulated Customer/Transaction REST API
  run            run the pipeline once   (--mode incremental|full, --engine pandas|spark)
  schedule       run the pipeline repeatedly on an interval
  serve          start the provisioning API
  init-db        create the serving schema (+ demo users outside production)
  status         show watermarks, table counts, last runs
  maintain       Delta OPTIMIZE (+ VACUUM dry run) on every table
  demo           self-contained walkthrough: day 1 -> no-change rerun -> day 2
"""

from __future__ import annotations

import argparse
import json
import logging
import shutil
import signal
import sys
import threading
import time

from lakehouse.config import Settings, get_settings
from lakehouse.logging_setup import configure_logging

log = logging.getLogger("lakehouse.cli")


def _start_source_api(settings: Settings, port: int, fail_every: int = 0, rate_limit_every: int = 0):
    import uvicorn

    from lakehouse.sim.mock_api import create_app
    app = create_app(settings.api_store_path, settings.source_api_key, fail_every, rate_limit_every)
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    for _ in range(100):
        if server.started:
            return server, thread
        time.sleep(0.05)
    raise RuntimeError("mock source API did not start")


def reset_workspace(settings: Settings) -> None:
    """Remove ONLY the paths this project owns under DATA_DIR (never the directory itself)."""
    for p in (settings.source_dir, settings.lake_dir, settings.state_path.parent):
        shutil.rmtree(p, ignore_errors=True)
    from lakehouse.serving import warehouse
    engine = warehouse.make_engine(settings.warehouse_url)
    warehouse.metadata.drop_all(engine)
    engine.dispose()


def cmd_generate(a, s: Settings) -> None:
    from lakehouse.sim.generate import generate_sources
    print(json.dumps(generate_sources(s, n_customers=a.customers, seed=a.seed), indent=2))


def cmd_advance(a, s: Settings) -> None:
    from lakehouse.sim.generate import advance_day
    print(json.dumps(advance_day(s), indent=2))


def cmd_source_api(a, s: Settings) -> None:
    import uvicorn

    from lakehouse.sim.mock_api import create_app
    uvicorn.run(create_app(s.api_store_path, s.source_api_key, a.fail_every, a.rate_limit_every),
                host=a.host, port=a.port, log_level="info")


def cmd_run(a, s: Settings) -> int:
    from lakehouse.pipeline import run_pipeline, summarize
    run = run_pipeline(s, mode=a.mode, engine=a.engine)
    print(summarize(run))
    return 0 if run["status"] == "success" else (2 if run["status"] == "partial" else 1)


def cmd_schedule(a, s: Settings) -> int:
    from lakehouse.pipeline import run_pipeline
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    log.info("scheduler started: every %ds (Ctrl-C to stop)", a.interval)
    while not stop.is_set():
        started = time.monotonic()
        run = run_pipeline(s, mode="incremental", engine=a.engine)
        log.info("scheduled run %s -> %s", run["run_id"], run["status"])
        stop.wait(max(0.0, a.interval - (time.monotonic() - started)))
    log.info("scheduler stopped")
    return 0


def cmd_serve(a, s: Settings) -> None:
    import uvicorn
    uvicorn.run("lakehouse.api.main:app_factory", factory=True, host=a.host, port=a.port, log_level="info")


def cmd_status(a, s: Settings) -> None:
    from lakehouse.ingestion.state import StateStore
    from lakehouse.serving import warehouse
    from lakehouse.transform.delta_store import DeltaStore
    from lakehouse.transform.schemas import ALL_SPECS, QUARANTINE
    snap = StateStore(s.state_path).snapshot()
    store = DeltaStore(s.lake_dir / "delta")
    print("watermarks:", json.dumps({k: v.get("watermark") for k, v in snap.items() if isinstance(v, dict)
                                     and "watermark" in v}, indent=2))
    print("delta tables:", {n: {"rows": store.count(sp), "version": store.version(sp)}
                            for n, sp in ALL_SPECS.items() if store.exists(sp)})
    if store.exists(QUARANTINE):
        q = store.read(QUARANTINE, columns=["entity", "reason"])
        print("quarantine:", q.groupby(["entity", "reason"]).size().to_dict())
    print("warehouse:", warehouse.table_counts(warehouse.make_engine(s.warehouse_url)))


def cmd_maintain(a, s: Settings) -> None:
    from lakehouse.transform.delta_store import DeltaStore
    from lakehouse.transform.schemas import ALL_SPECS, QUARANTINE
    store = DeltaStore(s.lake_dir / "delta")
    for name, spec in {**ALL_SPECS, QUARANTINE.full_name: QUARANTINE}.items():
        if store.exists(spec):
            print(name, store.maintenance(spec, dry_run=not a.vacuum))


def cmd_init_db(a, s: Settings) -> None:
    from lakehouse.serving import warehouse
    engine = warehouse.make_engine(s.warehouse_url)
    warehouse.init_schema(engine)
    if s.app_env.lower() != "production":
        print(f"demo users created: {warehouse.seed_demo_users(engine, s.demo_password)}")
    print("warehouse schema ready")


def cmd_demo(a, s: Settings) -> int:
    from lakehouse.ingestion.http_client import RetryPolicy
    from lakehouse.pipeline import run_pipeline, summarize
    from lakehouse.serving import warehouse
    from lakehouse.sim.generate import advance_day, generate_sources
    reset_workspace(s)
    print("== 1. generating SYNTHETIC source systems")
    print(json.dumps(generate_sources(s, n_customers=a.customers, seed=42), indent=2))
    server, _ = _start_source_api(s, a.source_port, fail_every=11)
    s = Settings(**{**s.__dict__, "source_api_url": f"http://127.0.0.1:{a.source_port}"})
    policy = RetryPolicy(max_attempts=s.max_retries, base_delay=0.05, max_delay=0.5)
    try:
        print("\n== 2. first run (source API fails every 11th request: watch the retries column)")
        print(summarize(run_pipeline(s, retry_policy=policy, engine=a.engine)))
        print("\n== 3. immediate re-run, nothing changed at the source (expect no new / updated rows)")
        print(summarize(run_pipeline(s, retry_policy=policy, engine=a.engine)))
        print("\n== 4. one day of source activity")
        print(json.dumps(advance_day(s), indent=2))
        print("\n== 5. incremental run (compare new / updated with the activity above)")
        print(summarize(run_pipeline(s, retry_policy=policy, engine=a.engine)))
    finally:
        server.should_exit = True
    print("\nwarehouse row counts:", warehouse.table_counts(warehouse.make_engine(s.warehouse_url)))
    print("\nNext: `lakehouse serve` then open http://127.0.0.1:8000/docs  (users: analyst, data_engineer, auditor, "
          "admin; password = DEMO_PASSWORD)")
    return 0


def main(argv: list[str] | None = None) -> int:
    configure_logging()
    p = argparse.ArgumentParser(prog="lakehouse", description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    g = sub.add_parser("generate"); g.add_argument("--customers", type=int, default=1000); g.add_argument("--seed", type=int, default=42)
    sub.add_parser("advance-day")
    sa = sub.add_parser("source-api"); sa.add_argument("--host", default="127.0.0.1"); sa.add_argument("--port", type=int, default=8001)
    sa.add_argument("--fail-every", type=int, default=0); sa.add_argument("--rate-limit-every", type=int, default=0)
    r = sub.add_parser("run"); r.add_argument("--mode", choices=["incremental", "full"], default="incremental")
    r.add_argument("--engine", choices=["pandas", "spark"], default="pandas")
    sc = sub.add_parser("schedule"); sc.add_argument("--interval", type=int, default=300); sc.add_argument("--engine", choices=["pandas", "spark"], default="pandas")
    sv = sub.add_parser("serve"); sv.add_argument("--host", default="127.0.0.1"); sv.add_argument("--port", type=int, default=8000)
    sub.add_parser("init-db")
    sub.add_parser("status")
    m = sub.add_parser("maintain"); m.add_argument("--vacuum", action="store_true", help="actually delete files older than 7 days")
    d = sub.add_parser("demo"); d.add_argument("--customers", type=int, default=1000); d.add_argument("--source-port", type=int, default=8001)
    d.add_argument("--engine", choices=["pandas", "spark"], default="pandas")
    a = p.parse_args(argv)
    s = get_settings()
    handlers = {"generate": cmd_generate, "advance-day": cmd_advance, "source-api": cmd_source_api, "run": cmd_run,
                "schedule": cmd_schedule, "serve": cmd_serve, "init-db": cmd_init_db, "status": cmd_status, "maintain": cmd_maintain,
                "demo": cmd_demo}
    rc = handlers[a.cmd](a, s)
    return rc if isinstance(rc, int) else 0


if __name__ == "__main__":
    sys.exit(main())
