from __future__ import annotations

import argparse
import asyncio
import os
import re
import sys
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import asyncpg
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
SCHEMA_PATH = ROOT_DIR / "db" / "schema.sql"
SAFE_DB_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _extract_db_and_admin_dsn(dsn: str) -> tuple[str, str]:
    parsed = urlsplit(dsn)
    db_name = parsed.path.lstrip("/")
    if not db_name:
        raise ValueError("DATABASE_URL must include a database name in its path.")
    if not SAFE_DB_NAME_RE.match(db_name):
        raise ValueError(
            f"Refusing to auto-create database with unsafe identifier: {db_name!r}"
        )
    admin_dsn = urlunsplit(
        (parsed.scheme, parsed.netloc, "/postgres", parsed.query, parsed.fragment)
    )
    return db_name, admin_dsn


async def ensure_database_exists(dsn: str) -> None:
    db_name, admin_dsn = _extract_db_and_admin_dsn(dsn)
    conn = await asyncpg.connect(dsn=admin_dsn, timeout=5.0)
    try:
        exists = await conn.fetchval(
            "SELECT 1 FROM pg_database WHERE datname = $1",
            db_name,
        )
        if not exists:
            await conn.execute(f'CREATE DATABASE "{db_name}"')
            print(f"Created database '{db_name}'.")
        else:
            print(f"Database '{db_name}' already exists.")
    finally:
        await conn.close()


async def apply_schema(dsn: str, create_db: bool = False) -> None:
    if create_db:
        await ensure_database_exists(dsn)

    schema_sql = SCHEMA_PATH.read_text(encoding="utf-8")
    conn = await asyncpg.connect(dsn=dsn, timeout=5.0)
    try:
        await conn.execute(schema_sql)
        tables = await conn.fetch(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'public'
              AND table_name IN ('coupons', 'redemptions', 'idempotency_keys')
            ORDER BY table_name
            """
        )
        table_names = [row["table_name"] for row in tables]
        print(f"Applied {SCHEMA_PATH.relative_to(ROOT_DIR)} successfully.")
        print(f"Verified tables: {', '.join(table_names)}")
    finally:
        await conn.close()


def main() -> int:
    load_dotenv(override=False)

    parser = argparse.ArgumentParser(
        description="Apply the hand-authored PostgreSQL schema (db/schema.sql)."
    )
    parser.add_argument(
        "--database-url",
        default=os.getenv(
            "DATABASE_URL",
            "postgresql://postgres:postgres@localhost:5432/coupon_service",
        ),
        help="PostgreSQL connection DSN (defaults to DATABASE_URL from environment/.env).",
    )
    parser.add_argument(
        "--create-db",
        action="store_true",
        help="Create the target database via the 'postgres' maintenance database if missing.",
    )
    args = parser.parse_args()

    try:
        asyncio.run(apply_schema(args.database_url, create_db=args.create_db))
    except Exception as exc:
        print(f"ERROR: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
