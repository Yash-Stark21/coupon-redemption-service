from __future__ import annotations

import os
from dataclasses import dataclass
from functools import lru_cache

from dotenv import load_dotenv

# Load .env without overriding explicit process environment variables (e.g. INSTANCE_ID)
load_dotenv(override=False)


@dataclass(frozen=True)
class Settings:
    database_url: str
    instance_id: str
    db_pool_min_size: int
    db_pool_max_size: int
    db_command_timeout: float


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings(
        database_url=os.getenv(
            "DATABASE_URL",
            "postgresql://postgres:postgres@localhost:5432/coupon_service",
        ),
        instance_id=os.getenv("INSTANCE_ID", f"app-{os.getpid()}"),
        db_pool_min_size=int(os.getenv("DB_POOL_MIN_SIZE", "5")),
        db_pool_max_size=int(os.getenv("DB_POOL_MAX_SIZE", "25")),
        db_command_timeout=float(os.getenv("DB_COMMAND_TIMEOUT", "10.0")),
    )
