from __future__ import annotations

import os
import subprocess
import sys
import time
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from urllib.parse import urlparse

import asyncpg
import httpx
import pytest
import pytest_asyncio
from dotenv import load_dotenv

load_dotenv(override=False)

ROOT_DIR = Path(__file__).resolve().parent.parent
SCHEMA_PATH = ROOT_DIR / "db" / "schema.sql"
DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@localhost:5432/coupon_service"


def _get_database_url() -> str:
    return os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL)


def _is_healthy(url: str) -> dict | None:
    try:
        resp = httpx.get(f"{url}/health", timeout=1.5)
        if resp.status_code == 200:
            return resp.json()
    except Exception:
        return None
    return None


def _wait_for_health(
    url: str,
    proc: subprocess.Popen[bytes] | None = None,
    timeout_seconds: float = 20.0,
) -> dict:
    deadline = time.monotonic() + timeout_seconds
    last_error = "no response"
    while time.monotonic() < deadline:
        if proc is not None and proc.poll() is not None:
            raise RuntimeError(
                f"Server {url} (PID={proc.pid}) exited prematurely with code {proc.returncode}"
            )
        try:
            resp = httpx.get(f"{url}/health", timeout=2.0)
            if resp.status_code == 200:
                return resp.json()
            last_error = f"HTTP {resp.status_code}: {resp.text}"
        except Exception as exc:
            last_error = str(exc)
        time.sleep(0.2)
    raise RuntimeError(f"Server {url} failed health check within {timeout_seconds}s: {last_error}")


@pytest.fixture(scope="session")
def dual_instance_urls() -> Iterator[tuple[str, str]]:
    """Provide URLs for two independent local FastAPI OS processes.

    If APP1_URL and APP2_URL are already live (e.g. started manually via
    scripts/run_dual_instances.py), tests target them directly. Otherwise,
    two separate `uvicorn` OS subprocesses are spawned for the test session
    and verified to have distinct PIDs.
    """
    url1 = os.getenv("APP1_URL", "http://127.0.0.1:8001").rstrip("/")
    url2 = os.getenv("APP2_URL", "http://127.0.0.1:8002").rstrip("/")

    h1 = _is_healthy(url1)
    h2 = _is_healthy(url2)

    spawned: list[subprocess.Popen[bytes]] = []
    spawned_by_url: dict[str, subprocess.Popen[bytes]] = {}
    try:
        if h1 is None or h2 is None:
            for instance_id, url, health in (("app1", url1, h1), ("app2", url2, h2)):
                if health is not None:
                    continue
                parsed = urlparse(url)
                host = parsed.hostname or "127.0.0.1"
                port = parsed.port or (8001 if instance_id == "app1" else 8002)
                env = os.environ.copy()
                env["INSTANCE_ID"] = instance_id
                env["DATABASE_URL"] = _get_database_url()
                proc = subprocess.Popen(
                    [
                        sys.executable,
                        "-m",
                        "uvicorn",
                        "app.main:app",
                        "--host",
                        host,
                        "--port",
                        str(port),
                        "--log-level",
                        "warning",
                    ],
                    cwd=str(ROOT_DIR),
                    env=env,
                )
                spawned.append(proc)
                spawned_by_url[url] = proc

            h1 = _wait_for_health(url1, proc=spawned_by_url.get(url1))
            h2 = _wait_for_health(url2, proc=spawned_by_url.get(url2))

        assert h1["pid"] != h2["pid"], (
            f"Expected two distinct OS processes, but both URLs reported PID={h1['pid']}"
        )
        assert h1["instance_id"] != h2["instance_id"], (
            f"Expected distinct instance IDs, got {h1['instance_id']!r} and {h2['instance_id']!r}"
        )
        yield (url1, url2)
    finally:
        for proc in spawned:
            if proc.poll() is None:
                proc.terminate()
        for proc in spawned:
            try:
                proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                proc.kill()


@pytest_asyncio.fixture(scope="session")
async def db_pool() -> AsyncIterator[asyncpg.Pool]:
    dsn = _get_database_url()
    schema_sql = SCHEMA_PATH.read_text(encoding="utf-8")
    pool = await asyncpg.create_pool(dsn=dsn, min_size=2, max_size=10)
    try:
        async with pool.acquire() as conn:
            await conn.execute(schema_sql)
        yield pool
    finally:
        await pool.close()


@pytest_asyncio.fixture(autouse=True)
async def clean_db(db_pool: asyncpg.Pool) -> None:
    """Truncate tables before each test for deterministic isolation."""
    async with db_pool.acquire() as conn:
        await conn.execute(
            "TRUNCATE TABLE redemptions, idempotency_keys, coupons RESTART IDENTITY CASCADE"
        )


@pytest_asyncio.fixture
async def http_client() -> AsyncIterator[httpx.AsyncClient]:
    limits = httpx.Limits(max_connections=200, max_keepalive_connections=100)
    async with httpx.AsyncClient(timeout=15.0, limits=limits) as client:
        yield client
