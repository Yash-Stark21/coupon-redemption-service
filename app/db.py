from __future__ import annotations

import asyncpg

from app.config import Settings


async def create_db_pool(settings: Settings) -> asyncpg.Pool:
    """Create the asyncpg connection pool against local PostgreSQL."""
    return await asyncpg.create_pool(
        dsn=settings.database_url,
        min_size=settings.db_pool_min_size,
        max_size=settings.db_pool_max_size,
        command_timeout=settings.db_command_timeout,
    )


async def close_db_pool(pool: asyncpg.Pool) -> None:
    """Gracefully close all pooled PostgreSQL connections."""
    await pool.close()
