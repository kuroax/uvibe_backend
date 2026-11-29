"""Bounded Psycopg connections shared with the queue connector."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import psycopg
from procrastinate import exceptions
from psycopg.conninfo import make_conninfo
from psycopg_pool import AsyncConnectionPool, PoolTimeout

from uvibe.config import Settings
from uvibe.features.conversions.application import DatabaseUnavailable


def conninfo(settings: Settings, role: str) -> str:
    if settings.database_password is None:
        raise ValueError("database password is required for this runtime")
    return make_conninfo(
        host=settings.database_host,
        port=settings.database_port,
        dbname=settings.database_name,
        user=role,
        password=settings.database_password.get_secret_value(),
        connect_timeout=2,
        options="-c search_path=uvibe_queue,pg_catalog -c statement_timeout=3500 "
        "-c lock_timeout=2500 -c idle_in_transaction_session_timeout=5000",
    )


@asynccontextmanager
async def database(settings: Settings, role: str) -> AsyncIterator[AsyncConnectionPool]:
    pool = AsyncConnectionPool(
        conninfo(settings, role),
        name=role,
        open=False,
        min_size=1,
        max_size=4,
        timeout=1.5,
        max_waiting=16,
        reconnect_timeout=10,
        check=AsyncConnectionPool.check_connection,
    )
    await pool.open()
    try:
        yield pool
    finally:
        await pool.close(timeout=3)


@asynccontextmanager
async def translate_database_error() -> AsyncIterator[None]:
    try:
        yield
    except (psycopg.Error, PoolTimeout, exceptions.ProcrastinateException) as exc:
        raise DatabaseUnavailable from exc
