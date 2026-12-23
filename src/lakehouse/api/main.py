"""Data provisioning API: validated, role-controlled access to the curated warehouse.

Run:  uvicorn lakehouse.api.main:app_factory --factory --port 8000      (docs at /docs)
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from lakehouse.api.routers import analytics, auth, datasets, ops
from lakehouse.api.security import LoginThrottle
from lakehouse.config import Settings, get_settings
from lakehouse.serving import warehouse as wh

log = logging.getLogger(__name__)

DESCRIPTION = ("Curated banking datasets served from the lakehouse. **Simulated environment: all data is synthetic.** "
               "Authenticate at `POST /auth/token`, then send `Authorization: Bearer <token>`.")


def create_app(settings: Settings | None = None, engine=None) -> FastAPI:
    """Build the app. Pass `engine` to reuse an existing database connection pool (tests, embedding)."""
    settings = settings or get_settings()
    settings.validate_for_runtime()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.engine = engine or wh.make_engine(settings.warehouse_url)
        wh.init_schema(app.state.engine)
        if settings.app_env != "production":
            wh.seed_demo_users(app.state.engine, settings.demo_password)
        yield
        if engine is None:
            app.state.engine.dispose()

    app = FastAPI(title="Banking Data Provisioning API", version="1.0.0", description=DESCRIPTION, lifespan=lifespan)
    app.state.settings = settings
    app.state.throttle = LoginThrottle()
    if engine is not None:  # usable without running the lifespan
        app.state.engine = engine

    @app.exception_handler(Exception)
    async def unhandled(request: Request, exc: Exception):
        log.exception("unhandled error on %s %s", request.method, request.url.path)
        return JSONResponse({"detail": "Internal server error"}, status_code=500)

    for module in (auth, ops, datasets, analytics):
        app.include_router(module.router)
    return app


def app_factory() -> FastAPI:
    return create_app()
