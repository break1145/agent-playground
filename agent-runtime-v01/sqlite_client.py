from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import aiosqlite

Params = Sequence[Any] | Mapping[str, Any]

DEFAULT_DB_PATH = Path(__file__).resolve().parent / "runtime.db"
DEFAULT_SCHEMA_PATH = Path(__file__).resolve().parent / "schema.sql"


class SQLiteClient:
    """Lightweight async SQLite client built on aiosqlite."""

    def __init__(self, db_path: str | Path = DEFAULT_DB_PATH, timeout: float = 5.0) -> None:
        self.db_path = Path(db_path)
        self.timeout = timeout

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
        async with self._connect() as conn:
            await conn.execute("PRAGMA journal_mode = WAL;")
            if schema_path is not None:
                await conn.executescript(Path(schema_path).read_text(encoding="utf-8"))
            await conn.commit()
        return self.db_path

    async def query(self, sql: str, params: Params = ()) -> list[dict[str, Any]]:
        """Execute a SQL statement and return all rows as dicts."""
        async with self._connect() as conn:
            async with conn.execute(sql, params) as cursor:
                rows = [dict(row) for row in await cursor.fetchall()] if cursor.description else []
            if conn.in_transaction:
                await conn.commit()
            return rows

    async def query_one(self, sql: str, params: Params = ()) -> dict[str, Any] | None:
        """Execute a SQL statement and return the first row as a dict, or None."""
        async with self._connect() as conn:
            async with conn.execute(sql, params) as cursor:
                row = await cursor.fetchone() if cursor.description else None
            if conn.in_transaction:
                await conn.commit()
            return dict(row) if row is not None else None

    async def execute(self, sql: str, params: Params = ()) -> int:
        """Execute a write/DDL SQL statement and return affected row count."""
        async with self._connect() as conn:
            async with conn.execute(sql, params) as cursor:
                rowcount = cursor.rowcount
            await conn.commit()
            return rowcount

    async def executescript(self, sql_script: str) -> None:
        """Execute multiple SQL statements (e.g. schema initialization)."""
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
