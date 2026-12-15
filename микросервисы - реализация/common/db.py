"""Подключение к PostgreSQL и создание таблиц при старте сервиса."""
import asyncio
import json
import logging
from datetime import datetime, timezone

import asyncpg

log = logging.getLogger("db")

# Общие таблицы: outbox у сервисов-источников событий, processed_events у потребителей (ADR-003, ADR-004)
OUTBOX_SQL = """
CREATE TABLE IF NOT EXISTS outbox (
    event_id    uuid PRIMARY KEY,
    event_type  text NOT NULL,
    payload     jsonb NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    sent_at     timestamptz
);
"""

PROCESSED_EVENTS_SQL = """
CREATE TABLE IF NOT EXISTS processed_events (
    event_id      text PRIMARY KEY,
    processed_at  timestamptz NOT NULL DEFAULT now()
);
"""


async def _init_connection(conn):
    # uuid отдаем строками, jsonb — словарями
    await conn.set_type_codec("uuid", encoder=str, decoder=str, schema="pg_catalog", format="text")
    await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")


async def create_pool(dsn: str, schema_sql: str) -> asyncpg.Pool:
    for attempt in range(1, 31):
        try:
            pool = await asyncpg.create_pool(dsn, min_size=1, max_size=10, init=_init_connection)
            break
        except (OSError, asyncpg.PostgresError) as e:
            log.warning("база недоступна (%s), попытка %s", e, attempt)
            await asyncio.sleep(2)
    else:
        raise RuntimeError("не удалось подключиться к базе")
    async with pool.acquire() as conn:
        await conn.execute(schema_sql)
    return pool


def iso(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def now() -> datetime:
    return datetime.now(timezone.utc)
