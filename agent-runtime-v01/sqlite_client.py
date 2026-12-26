from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from weakref import WeakKeyDictionary

import aiosqlite

Params = Sequence[Any] | Mapping[str, Any]

DEFAULT_DB_PATH = Path(__file__).resolve().parent / "runtime.db"
DEFAULT_SCHEMA_PATH = Path(__file__).resolve().parent / "schema.sql"
_WRITE_SQL_KEYWORDS = {
    "INSERT",
    "UPDATE",
    "DELETE",
    "REPLACE",
    "CREATE",
    "DROP",
    "ALTER",
    "PRAGMA",
    "VACUUM",
    "REINDEX",
}


def _is_write_sql(sql: str) -> bool:
    stripped = sql.lstrip()
    if not stripped:
        return False
    first = stripped.split(None, 1)[0].rstrip(";").upper()
    return first in _WRITE_SQL_KEYWORDS


class SQLiteClient:
    """Lightweight async SQLite client built on aiosqlite."""

    def __init__(self, db_path: str | Path = DEFAULT_DB_PATH, timeout: float = 15.0) -> None:
        self.db_path = Path(db_path)
        self.timeout = timeout
        self._write_locks: WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = WeakKeyDictionary()
        self._read_sems: WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Semaphore] = WeakKeyDictionary()

    def _get_write_lock(self) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        lock = self._write_locks.get(loop)
        if lock is None:
            lock = asyncio.Lock()
            self._write_locks[loop] = lock
        return lock

    def _get_read_sem(self) -> asyncio.Semaphore:
        loop = asyncio.get_running_loop()
        sem = self._read_sems.get(loop)
        if sem is None:
            sem = asyncio.Semaphore(32)
            self._read_sems[loop] = sem
        return sem

    @asynccontextmanager
    async def _connect(self, *, isolation_level: str | None = "") -> AsyncIterator[aiosqlite.Connection]:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        async with aiosqlite.connect(
            self.db_path, timeout=self.timeout, isolation_level=isolation_level
        ) as conn:
            conn.row_factory = aiosqlite.Row
            await conn.execute("PRAGMA foreign_keys = ON;")
            await conn.execute(f"PRAGMA busy_timeout = {int(self.timeout * 1000)};")
            yield conn

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[aiosqlite.Connection]:
        """Run multiple SQL statements atomically in a single transaction."""
        async with self._get_write_lock():
            async with self._connect(isolation_level=None) as conn:
                await conn.execute("BEGIN IMMEDIATE;")
                try:
                    yield conn
                except BaseException:
                    if conn.in_transaction:
                        await conn.execute("ROLLBACK;")
                    raise
                else:
                    if conn.in_transaction:
                        await conn.execute("COMMIT;")

    async def init(self, schema_path: str | Path | None = DEFAULT_SCHEMA_PATH) -> Path:
        """Create the SQLite file if missing, enable WAL mode, and apply schema."""
        async with self._get_write_lock():
            async with self._connect() as conn:
                await conn.execute("PRAGMA journal_mode = WAL;")
                await conn.execute("PRAGMA synchronous = NORMAL;")
                if schema_path is not None:
                    await conn.executescript(Path(schema_path).read_text(encoding="utf-8"))
                await conn.commit()
        return self.db_path

    async def query(self, sql: str, params: Params = ()) -> list[dict[str, Any]]:
        """Execute a SQL statement and return all rows as dicts."""
        gate = self._get_write_lock() if _is_write_sql(sql) else self._get_read_sem()
        async with gate:
            async with self._connect() as conn:
                async with conn.execute(sql, params) as cursor:
                    rows = [dict(row) for row in await cursor.fetchall()] if cursor.description else []
                if conn.in_transaction:
                    await conn.commit()
                return rows

    async def query_one(self, sql: str, params: Params = ()) -> dict[str, Any] | None:
        """Execute a SQL statement and return the first row as a dict, or None."""
        gate = self._get_write_lock() if _is_write_sql(sql) else self._get_read_sem()
        async with gate:
            async with self._connect() as conn:
                async with conn.execute(sql, params) as cursor:
                    row = await cursor.fetchone() if cursor.description else None
                if conn.in_transaction:
                    await conn.commit()
                return dict(row) if row is not None else None

    async def execute(self, sql: str, params: Params = ()) -> int:
        """Execute a write/DDL SQL statement and return affected row count."""
        async with self._get_write_lock():
            async with self._connect() as conn:
                async with conn.execute(sql, params) as cursor:
                    rowcount = cursor.rowcount
                await conn.commit()
                return rowcount

    async def executescript(self, sql_script: str) -> None:
        """Execute multiple SQL statements (e.g. schema initialization)."""
        async with self._get_write_lock():
            async with self._connect() as conn:
                await conn.executescript(sql_script)
                await conn.commit()


sqlite_client = SQLiteClient()
init = sqlite_client.init
init_db = sqlite_client.init
query = sqlite_client.query
query_one = sqlite_client.query_one
execute = sqlite_client.execute
executescript = sqlite_client.executescript


if __name__ == "__main__":
    async def _main() -> None:
        path = await init_db()
        row = await query_one("SELECT sqlite_version() AS version, 'ok' AS status;")
        tables = await query(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name;"
        )
        print(f"Initialized SQLite DB at: {path}")
        print(row)
        print("Tables:", [t["name"] for t in tables])

    asyncio.run(_main())
