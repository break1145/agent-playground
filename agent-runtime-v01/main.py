from __future__ import annotations

import logging
import os
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from uuid import uuid4

import uvicorn
from dotenv import load_dotenv
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, field_validator

BASE_DIR = Path(__file__).resolve().parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

# Load agent-runtime-v01/.env first, then repo-root .env (first match wins; shell env always wins).
load_dotenv(BASE_DIR / ".env", override=False)
load_dotenv(BASE_DIR.parent / ".env", override=False)

from runtime import AgentRuntime, SessionBusyError  # noqa: E402
from sqlite_client import SQLiteClient, sqlite_client  # noqa: E402

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("agent_runtime.main")


class CreateTurnRequest(BaseModel):
    content: str

    @field_validator("content")
    @classmethod
    def content_must_not_be_blank(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("content must not be empty")
        return stripped


def create_app(
    db: SQLiteClient = sqlite_client,
    runtime: AgentRuntime | None = None,
) -> FastAPI:
    rt = runtime or AgentRuntime(db=db)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        await db.init()
        recovered = await rt.recover_stale_turns()
        default_session_id = str(uuid4())
        app.state.db = db
        app.state.runtime = rt
        app.state.default_session_id = default_session_id

        print(f"\n=== agent-runtime-v01 ready ===")
        print(f"DB:                 {db.db_path}")
        print(f"Default session_id: {default_session_id}")
        if recovered:
            print(f"Recovered stale turns: {recovered}")
        print(f"Example CLI:        python {BASE_DIR.name}/cli.py --session-id {default_session_id}")
        print(
            f"Example curl:       curl -X POST http://127.0.0.1:8000/sessions/{default_session_id}/turns "
            "-H 'Content-Type: application/json' -d '{\"content\":\"查一下北京到上海的航班\"}'\n",
            flush=True,
        )
        try:
            yield
        finally:
            await rt.shutdown()

    app = FastAPI(title="agent-runtime-v01", lifespan=lifespan)
    app.state.db = db
    app.state.runtime = rt

    @app.post("/sessions/{session_id}/turns")
    async def create_turn(session_id: str, body: CreateTurnRequest) -> dict[str, str]:
        if not session_id.strip():
            raise HTTPException(status_code=400, detail="session_id must not be empty")
        try:
            return await rt.start_turn(session_id.strip(), body.content)
        except SessionBusyError as exc:
            raise HTTPException(
                status_code=409,
                detail={
                    "message": "Session already has a running turn",
                    "running_turn_id": exc.running_turn_id,
                },
            ) from exc

    @app.get("/turns/{turn_id}")
    async def get_turn(turn_id: str) -> dict[str, Any]:
        turn = await rt.get_turn_with_output(turn_id)
        if turn is None:
            raise HTTPException(status_code=404, detail=f"Turn not found: {turn_id}")
        return turn

    @app.get("/turns/{turn_id}/stream")
    async def stream_turn(
        turn_id: str,
        request: Request,
        last_event_id_header: str | None = Header(default=None, alias="Last-Event-ID"),
    ) -> StreamingResponse:
        last_event_id = 0
        if last_event_id_header is not None and last_event_id_header.strip() != "":
            try:
                last_event_id = int(last_event_id_header.strip())
            except ValueError as exc:
                raise HTTPException(
                    status_code=400,
                    detail=f"Invalid Last-Event-ID header: {last_event_id_header!r}",
                ) from exc
            if last_event_id < 0:
                raise HTTPException(status_code=400, detail="Last-Event-ID must be >= 0")

        turn = await rt.get_turn(turn_id)
        if turn is None:
            raise HTTPException(status_code=404, detail=f"Turn not found: {turn_id}")

        async def event_generator() -> AsyncIterator[str]:
            async for ev in rt.stream_events(turn_id, last_event_id=last_event_id):
                if await request.is_disconnected():
                    break
                if ev is None:
                    yield ": keepalive\n\n"
                    continue
                yield f"id: {ev['seq_id']}\nevent: {ev['event_type']}\ndata: {ev['payload_json']}\n\n"

        return StreamingResponse(
            event_generator(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    @app.post("/turns/{turn_id}/cancel")
    async def cancel_turn(turn_id: str) -> dict[str, Any]:
        result = await rt.request_cancel(turn_id)
        if result is None:
            raise HTTPException(status_code=404, detail=f"Turn not found: {turn_id}")
        return result

    return app


app = create_app()


if __name__ == "__main__":
    host = os.getenv("HOST", "0.0.0.0")
    port = int(os.getenv("PORT", "8000"))
    uvicorn.run(app, host=host, port=port, reload=False)
