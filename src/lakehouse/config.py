"""Central configuration, read from environment variables.

Everything has a safe local default so the project runs with zero setup, and every
value can be overridden from the environment (see .env.example) for Docker / CI.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

# Deliberately obvious: startup refuses to use this when APP_ENV=production.
DEV_JWT_SECRET = "dev-only-secret-change-me-0123456789abcdef"
DEV_SOURCE_API_KEY = "dev-source-key"
DEV_DEMO_PASSWORD = "demo-password-change-me"


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


@dataclass(frozen=True)
class Settings:
    data_dir: Path
    warehouse_url: str  # serving database (PostgreSQL in Docker, SQLite locally)
    core_db_url: str  # simulated "Account Database" source system
    source_api_url: str  # simulated Customer / Transaction API
    source_api_key: str
    page_size: int
    http_timeout: float
    max_retries: int
    jwt_secret: str
    jwt_ttl_minutes: int
    app_env: str
    demo_password: str
    max_orphan_retries: int = 10  # replays before an orphan is left in quarantine for good

    # ---- derived paths -------------------------------------------------
    @property
    def source_dir(self) -> Path:
        return self.data_dir / "source"

    @property
    def api_store_path(self) -> Path:
        return self.source_dir / "api_store.db"

    @property
    def payments_dir(self) -> Path:
        return self.source_dir / "payments"

    @property
    def loans_dir(self) -> Path:
        return self.source_dir / "loans"

    @property
    def lake_dir(self) -> Path:
        return self.data_dir / "lake"

    @property
    def raw_dir(self) -> Path:
        return self.lake_dir / "raw"

    @property
    def state_path(self) -> Path:
        return self.data_dir / "state" / "pipeline_state.json"

    def validate_for_runtime(self) -> None:
        """Fail fast if a production deployment still uses development secrets."""
        if self.app_env.lower() == "production":
            problems = []
            if self.jwt_secret == DEV_JWT_SECRET:
                problems.append("JWT_SECRET is the development default")
            if self.demo_password == DEV_DEMO_PASSWORD:
                problems.append("DEMO_PASSWORD is the development default")
            if self.source_api_key == DEV_SOURCE_API_KEY:
                problems.append("SOURCE_API_KEY is the development default")
            if problems:
                raise RuntimeError("Unsafe production configuration: " + "; ".join(problems))


def get_settings() -> Settings:
    data_dir = Path(os.environ.get("DATA_DIR", "data")).resolve()
    return Settings(
        data_dir=data_dir,
        warehouse_url=os.environ.get("WAREHOUSE_URL", f"sqlite:///{data_dir}/warehouse.db"),
        core_db_url=os.environ.get("CORE_DB_URL", f"sqlite:///{data_dir}/source/core_banking.db"),
        source_api_url=os.environ.get("SOURCE_API_URL", "http://127.0.0.1:8001"),
        source_api_key=os.environ.get("SOURCE_API_KEY", DEV_SOURCE_API_KEY),
        page_size=_int("API_PAGE_SIZE", 500),
        http_timeout=_float("HTTP_TIMEOUT_SECONDS", 15.0),
        max_retries=_int("HTTP_MAX_ATTEMPTS", 5),
        jwt_secret=os.environ.get("JWT_SECRET", DEV_JWT_SECRET),
        jwt_ttl_minutes=_int("JWT_TTL_MINUTES", 60),
        app_env=os.environ.get("APP_ENV", "development"),
        demo_password=os.environ.get("DEMO_PASSWORD", DEV_DEMO_PASSWORD),
        max_orphan_retries=_int("MAX_ORPHAN_RETRIES", 10),
    )
