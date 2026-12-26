from __future__ import annotations

import asyncio
import json
import logging
import os
import sqlite3
import time
from collections.abc import AsyncIterator, Coroutine
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, TypeVar
from uuid import uuid4

from openai import AsyncOpenAI

from sqlite_client import SQLiteClient, sqlite_client as default_sqlite_client
from tools import TOOLS_SCHEMA, dispatch_tool

logger = logging.getLogger("agent_runtime.runtime")
T = TypeVar("T")

TERMINAL_STATUSES = frozenset({"COMPLETED", "CANCELLED", "FAILED"})
TERMINAL_EVENTS = frozenset({"turn_done", "turn_cancelled", "error"})

DEFAULT_SYSTEM_PROMPT = (
    "You are a helpful flight-booking assistant. "
    "Use search_flights to query available flights and lock_seat to reserve a seat when requested. "
    "Never invent flight details or pass an idempotency key; respond concisely in the user's language."
)

DEFAULT_MAX_STEPS = 10
DEFAULT_LLM_TIMEOUT = 60.0
DEFAULT_TOOL_TIMEOUT = 30.0
DEFAULT_HEARTBEAT_SECONDS = 15.0


class SessionBusyError(Exception):
    """Raised when a session already has a RUNNING turn."""

    def __init__(self, session_id: str, running_turn_id: str) -> None:
        self.session_id = session_id
        self.running_turn_id = running_turn_id
        super().__init__(f"Session '{session_id}' already has a running turn: {running_turn_id}")


class _TurnCancelled(Exception):
    """Internal signal raised when a turn's cancel_event is triggered."""


@dataclass
class _ActiveTurn:
    turn_id: str
    session_id: str
    cancel_event: asyncio.Event = field(default_factory=asyncio.Event)
    task: asyncio.Task[None] | None = None


@dataclass(frozen=True)
class _ToolOutcome:
    tool_call_id: str
    name: str
    status: str  # "success" | "error" | "cancelled"
    content_json: str


def _dumps(payload: Any) -> str:
    return json.dumps(payload, ensure_ascii=False)


def _extract_usage_metrics(usage: Any) -> dict[str, int]:
    g = lambda o, k: o.get(k) if isinstance(o, dict) else getattr(o, k, None)
    pt = int(g(usage, "prompt_tokens") or 0)
    h = g(usage, "prompt_cache_hit_tokens")
    if h is None:
        d = g(usage, "prompt_tokens_details")
        h = g(d, "cached_tokens") if d is not None else None
    ht = int(h or 0)
    m = g(usage, "prompt_cache_miss_tokens")
    return {"prompt_tokens": pt, "prompt_cache_hit_tokens": ht, "prompt_cache_miss_tokens": int(m) if m is not None else max(0, pt - ht)}


class AgentRuntime:
    """Async multi-hop agent runtime with SQLite persistence, SSE replay, and cancellation."""

    def __init__(
        self,
        db: SQLiteClient = default_sqlite_client,
        *,
        llm_client: Any | None = None,
        model: str | None = None,
        system_prompt: str | None = DEFAULT_SYSTEM_PROMPT,
        max_steps: int = DEFAULT_MAX_STEPS,
        llm_timeout: float = DEFAULT_LLM_TIMEOUT,
        tool_timeout: float = DEFAULT_TOOL_TIMEOUT,
        heartbeat_seconds: float = DEFAULT_HEARTBEAT_SECONDS,
        metrics_log_path: str | Path | None = None,
    ) -> None:
        self.db = db
        self._llm_client = llm_client
        self._model = model
        self.system_prompt = system_prompt
        self.max_steps = max_steps
        self.llm_timeout = llm_timeout
        self.tool_timeout = tool_timeout
        self.heartbeat_seconds = heartbeat_seconds
        self.metrics_log_path = Path(metrics_log_path) if metrics_log_path else None
        self._active_turns: dict[str, _ActiveTurn] = {}
        self._waiters: dict[str, set[asyncio.Event]] = {}

    def _get_model(self) -> str:
        return self._model or os.getenv("OPENAI_MODEL", "gpt-4o-mini")

    def _get_llm_client(self) -> Any:
        if self._llm_client is not None:
            return self._llm_client
        api_key = os.getenv("OPENAI_API_KEY")
        if not api_key:
            raise RuntimeError("OPENAI_API_KEY is not configured.")
        self._llm_client = AsyncOpenAI(
            api_key=api_key,
            base_url=os.getenv("OPENAI_BASE_URL") or None,
            timeout=self.llm_timeout,
        )
        return self._llm_client

    # --- Notification & gapless SSE replay ---

    def _subscribe(self, turn_id: str) -> asyncio.Event:
        waiter = asyncio.Event()
        self._waiters.setdefault(turn_id, set()).add(waiter)
        return waiter

    def _unsubscribe(self, turn_id: str, waiter: asyncio.Event) -> None:
        waiters = self._waiters.get(turn_id)
        if waiters:
            waiters.discard(waiter)
            if not waiters:
                self._waiters.pop(turn_id, None)

    def _notify(self, turn_id: str) -> None:
        for waiter in list(self._waiters.get(turn_id, ())):
            waiter.set()

    async def get_turn(self, turn_id: str) -> dict[str, Any] | None:
        return await self.db.query_one(
            "SELECT turn_id, session_id, status, created_at FROM turns WHERE turn_id = ?;",
            (turn_id,),
        )

    async def get_turn_with_output(self, turn_id: str) -> dict[str, Any] | None:
        turn = await self.get_turn(turn_id)
        if turn is None:
            return None
        row = await self.db.query_one(
            "SELECT content FROM messages WHERE turn_id = ? AND role = 'assistant' ORDER BY id DESC LIMIT 1;",
            (turn_id,),
        )
        turn["output"] = row["content"] if row is not None else None
        return turn

    async def get_events_after(self, turn_id: str, after_seq_id: int) -> list[dict[str, Any]]:
        return await self.db.query(
            "SELECT seq_id, turn_id, event_type, payload_json "
            "FROM turn_events WHERE turn_id = ? AND seq_id > ? ORDER BY seq_id ASC;",
            (turn_id, after_seq_id),
        )

    async def stream_events(self, turn_id: str, last_event_id: int = 0) -> AsyncIterator[dict[str, Any] | None]:
        """Yield gapless turn events strictly after last_event_id; yield None on heartbeat."""
        last_seq = last_event_id
        # Subscribe BEFORE reading DB so concurrent writes cannot be missed.
        waiter = self._subscribe(turn_id)
        try:
            while True:
                waiter.clear()
                for ev in await self.get_events_after(turn_id, last_seq):
                    last_seq = ev["seq_id"]
                    yield ev
                    if ev["event_type"] in TERMINAL_EVENTS:
                        return

                turn = await self.get_turn(turn_id)
                if turn is None or turn["status"] in TERMINAL_STATUSES:
                    # Final drain in case the terminal event committed right before reading status.
                    for ev in await self.get_events_after(turn_id, last_seq):
                        yield ev
                    return

                try:
                    await asyncio.wait_for(waiter.wait(), timeout=self.heartbeat_seconds)
                except asyncio.TimeoutError:
                    yield None
        finally:
            self._unsubscribe(turn_id, waiter)

    # --- Persistence helpers ---

    async def _append_event(self, turn_id: str, event_type: str, payload: dict[str, Any]) -> int:
        row = await self.db.query_one(
            "INSERT INTO turn_events (turn_id, event_type, payload_json) VALUES (?, ?, ?) RETURNING seq_id;",
            (turn_id, event_type, _dumps(payload)),
        )
        assert row is not None
        self._notify(turn_id)
        return int(row["seq_id"])

    async def _repair_orphan_tool_calls(
        self,
        conn: Any,
        session_id: str,
        turn_id: str,
        *,
        tool_status: str,
        message_text: str,
        event_error: str,
    ) -> int:
        """Atomically insert placeholder role='tool' rows (and tool_fail events) for unanswered tool_call_ids."""
        msg_cur = await conn.execute(
            "SELECT step_idx, role, tool_calls_json, tool_call_id FROM messages WHERE turn_id = ? ORDER BY id ASC;",
            (turn_id,),
        )
        turn_msgs = await msg_cur.fetchall()
        answered = {m["tool_call_id"] for m in turn_msgs if m["role"] == "tool" and m["tool_call_id"]}

        ev_cur = await conn.execute(
            "SELECT payload_json FROM turn_events WHERE turn_id = ? AND event_type IN ('tool_done', 'tool_fail');",
            (turn_id,),
        )
        completed_event_ids: set[str] = set()
        for ev_row in await ev_cur.fetchall():
            try:
                ev_payload = json.loads(ev_row["payload_json"])
            except json.JSONDecodeError:
                continue
            ev_tc_id = ev_payload.get("tool_call_id")
            if ev_tc_id:
                completed_event_ids.add(ev_tc_id)

        repaired = 0
        for m in turn_msgs:
            if m["role"] != "assistant" or not m["tool_calls_json"]:
                continue
            for tc in json.loads(m["tool_calls_json"]):
                tc_id = tc.get("id")
                if not tc_id or tc_id in answered:
                    continue
                tc_name = (tc.get("function") or {}).get("name", "")
                placeholder = _dumps({"status": tool_status, "message": message_text})
                await conn.execute(
                    "INSERT INTO messages (session_id, turn_id, step_idx, role, content, tool_call_id) "
                    "VALUES (?, ?, ?, 'tool', ?, ?);",
                    (session_id, turn_id, m["step_idx"], placeholder, tc_id),
                )
                if tc_id not in completed_event_ids:
                    await conn.execute(
                        "INSERT INTO turn_events (turn_id, event_type, payload_json) VALUES (?, 'tool_fail', ?);",
                        (
                            turn_id,
                            _dumps({
                                "tool_call_id": tc_id,
                                "name": tc_name,
                                "step_idx": m["step_idx"],
                                "status": tool_status,
                                "error": event_error,
                            }),
                        ),
                    )
                    completed_event_ids.add(tc_id)
                answered.add(tc_id)
                repaired += 1
        return repaired

    async def _finalize_turn(self, turn_id: str, status: str, event_type: str, payload: dict[str, Any]) -> bool:
        """Atomically repair orphan tool_calls (on CANCELLED/FAILED), transition RUNNING -> terminal, and emit terminal event."""
        async with self.db.transaction() as conn:
            turn_cur = await conn.execute(
                "SELECT session_id FROM turns WHERE turn_id = ? AND status = 'RUNNING';",
                (turn_id,),
            )
            turn_row = await turn_cur.fetchone()
            if turn_row is None:
                return False
            session_id = turn_row["session_id"]

            if status in {"CANCELLED", "FAILED"}:
                is_cancelled = status == "CANCELLED"
                await self._repair_orphan_tool_calls(
                    conn,
                    session_id,
                    turn_id,
                    tool_status="cancelled" if is_cancelled else "error",
                    message_text=(
                        "Tool execution was cancelled."
                        if is_cancelled
                        else "Turn failed while tool execution was in progress."
                    ),
                    event_error=(
                        "Tool execution was cancelled."
                        if is_cancelled
                        else str(payload.get("error") or "turn failed while tool was running")
                    ),
                )

            cur = await conn.execute(
                "UPDATE turns SET status = ? WHERE turn_id = ? AND status = 'RUNNING';",
                (status, turn_id),
            )
            if cur.rowcount == 0:
                return False
            await conn.execute(
                "INSERT INTO turn_events (turn_id, event_type, payload_json) VALUES (?, ?, ?);",
                (turn_id, event_type, _dumps(payload)),
            )
        self._notify(turn_id)
        return True

    async def _record_tool_fail(
        self, turn_id: str, step_idx: int, tc_id: str, name: str, status: str, message: str
    ) -> _ToolOutcome:
        await self._append_event(
            turn_id,
            "tool_fail",
            {"tool_call_id": tc_id, "name": name, "step_idx": step_idx, "status": status, "error": message},
        )
        body = {"status": status, "message" if status == "cancelled" else "error": message}
        return _ToolOutcome(tool_call_id=tc_id, name=name, status=status, content_json=_dumps(body))

    async def _get_all_messages(self, session_id: str) -> list[dict[str, Any]]:
        rows = await self.db.query(
            "SELECT role, content, tool_calls_json, tool_call_id FROM messages WHERE session_id = ? ORDER BY id ASC;",
            (session_id,),
        )
        messages: list[dict[str, Any]] = []
        if self.system_prompt:
            messages.append({"role": "system", "content": self.system_prompt})
        for row in rows:
            role = row["role"]
            msg: dict[str, Any] = {"role": role, "content": row["content"]}
            if role == "assistant" and row["tool_calls_json"]:
                msg["tool_calls"] = json.loads(row["tool_calls_json"])
            elif role == "tool":
                msg["tool_call_id"] = row["tool_call_id"]
                if msg["content"] is None:
                    msg["content"] = ""
            elif msg["content"] is None:
                msg["content"] = ""
            messages.append(msg)
        return messages

    # --- Lifecycle: recovery, start, cancel, shutdown ---

    async def recover_stale_turns(self) -> list[str]:
        """Mark leftover RUNNING turns as FAILED and repair dangling assistant tool_calls."""
        stale = await self.db.query(
            "SELECT turn_id, session_id FROM turns WHERE status = 'RUNNING' ORDER BY created_at ASC;"
        )
        recovered: list[str] = []
        for turn in stale:
            turn_id, session_id = turn["turn_id"], turn["session_id"]
            async with self.db.transaction() as conn:
                cur = await conn.execute(
                    "UPDATE turns SET status = 'FAILED' WHERE turn_id = ? AND status = 'RUNNING';",
                    (turn_id,),
                )
                if cur.rowcount == 0:
                    continue
                await self._repair_orphan_tool_calls(
                    conn,
                    session_id,
                    turn_id,
                    tool_status="error",
                    message_text="Server restarted while tool execution was in progress.",
                    event_error="server restarted while tool was running",
                )
                await conn.execute(
                    "INSERT INTO turn_events (turn_id, event_type, payload_json) VALUES (?, 'error', ?);",
                    (turn_id, _dumps({"error": "server restarted while turn was running"})),
                )
            recovered.append(turn_id)
            logger.warning("Recovered stale RUNNING turn %s (session=%s)", turn_id, session_id)
        return recovered

    async def start_turn(self, session_id: str, user_content: str) -> dict[str, str]:
        """Atomically create a RUNNING turn + user message and launch the background loop."""
        turn_id = str(uuid4())
        try:
            async with self.db.transaction() as conn:
                await conn.execute(
                    "INSERT INTO turns (turn_id, session_id, status) VALUES (?, ?, 'RUNNING');",
                    (turn_id, session_id),
                )
                await conn.execute(
                    "INSERT INTO messages (session_id, turn_id, step_idx, role, content) VALUES (?, ?, 0, 'user', ?);",
                    (session_id, turn_id, user_content),
                )
        except sqlite3.IntegrityError as exc:
            existing = await self.db.query_one(
                "SELECT turn_id FROM turns WHERE session_id = ? AND status = 'RUNNING' LIMIT 1;",
                (session_id,),
            )
            if existing is not None:
                raise SessionBusyError(session_id, existing["turn_id"]) from exc
            raise

        active = _ActiveTurn(turn_id=turn_id, session_id=session_id)
        self._active_turns[turn_id] = active
        active.task = asyncio.create_task(self._run_turn(active), name=f"turn-{turn_id}")
        return {"turn_id": turn_id, "session_id": session_id, "status": "RUNNING"}

    async def request_cancel(self, turn_id: str, *, timeout: float = 5.0) -> dict[str, Any] | None:
        """Signal an active turn to cancel and wait for finalization; idempotently return status for terminal turns."""
        turn = await self.get_turn(turn_id)
        if turn is None:
            return None
        if turn["status"] in TERMINAL_STATUSES:
            return {"turn_id": turn_id, "status": turn["status"], "cancelled": turn["status"] == "CANCELLED"}
        active = self._active_turns.get(turn_id)
        if active is not None:
            active.cancel_event.set()
            task = active.task
            if task is not None and not task.done():
                try:
                    await asyncio.wait_for(asyncio.shield(task), timeout=timeout)
                except asyncio.TimeoutError:
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
                except Exception:
                    pass
        refreshed = await self.get_turn(turn_id)
        status = refreshed["status"] if refreshed is not None else turn["status"]
        return {"turn_id": turn_id, "status": status, "cancelled": status == "CANCELLED"}

    async def wait_for_turn(self, turn_id: str) -> None:
        active = self._active_turns.get(turn_id)
        if active is not None and active.task is not None:
            await asyncio.gather(active.task, return_exceptions=True)

    async def shutdown(self, timeout: float = 5.0) -> None:
        """Signal all active turns to cancel and wait briefly for clean shutdown."""
        tasks: list[asyncio.Task[None]] = []
        for active in list(self._active_turns.values()):
            active.cancel_event.set()
            if active.task is not None and not active.task.done():
                tasks.append(active.task)
        if tasks:
            _, pending = await asyncio.wait(tasks, timeout=timeout)
            for t in pending:
                t.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)

    # --- Internal execution helpers ---

    async def _await_or_cancel(
        self, awaitable: Coroutine[Any, Any, T], cancel_event: asyncio.Event, *, timeout: float | None = None
    ) -> T:
        if cancel_event.is_set():
            awaitable.close()
            raise _TurnCancelled()
        work_task = asyncio.create_task(awaitable)
        cancel_task = asyncio.create_task(cancel_event.wait())
        try:
            done, _ = await asyncio.wait({work_task, cancel_task}, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
            if work_task in done:
                return work_task.result()
            work_task.cancel()
            await asyncio.gather(work_task, return_exceptions=True)
            raise _TurnCancelled() if cancel_event.is_set() else asyncio.TimeoutError()
        except BaseException:
            if not work_task.done():
                work_task.cancel()
                await asyncio.gather(work_task, return_exceptions=True)
            raise
        finally:
            if not cancel_task.done():
                cancel_task.cancel()
                await asyncio.gather(cancel_task, return_exceptions=True)

    async def _call_llm_stream(
        self, turn_id: str, step_idx: int, messages: list[dict[str, Any]], cancel_event: asyncio.Event
    ) -> tuple[str | None, list[dict[str, Any]]]:
        client = self._get_llm_client()
        req_start = time.perf_counter()
        ttft_ms: float | None = None
        usage: Any = None
        stream = await self._await_or_cancel(
            client.chat.completions.create(
                model=self._get_model(),
                messages=messages,
                tools=TOOLS_SCHEMA,
                tool_choice="auto",
                stream=True,
                stream_options={"include_usage": True},
            ),
            cancel_event,
            timeout=self.llm_timeout,
        )
        content_parts: list[str] = []
        tool_calls_by_idx: dict[int, dict[str, Any]] = {}
        try:
            aiter = stream.__aiter__()
            while True:
                try:
                    chunk = await self._await_or_cancel(aiter.__anext__(), cancel_event, timeout=self.llm_timeout)
                except StopAsyncIteration:
                    break
                chunk_usage = getattr(chunk, "usage", None)
                if chunk_usage is not None:
                    usage = chunk_usage
                choices = getattr(chunk, "choices", None) or []
                delta = getattr(choices[0], "delta", None) if choices else None
                if delta is None:
                    continue
                piece = getattr(delta, "content", None)
                if ttft_ms is None and (piece or getattr(delta, "tool_calls", None)):
                    ttft_ms = round((time.perf_counter() - req_start) * 1000.0, 2)
                if piece:
                    content_parts.append(piece)
                    await self._append_event(turn_id, "text_delta", {"delta": piece, "step_idx": step_idx})
                for tc_delta in getattr(delta, "tool_calls", None) or []:
                    entry = tool_calls_by_idx.setdefault(
                        tc_delta.index, {"id": "", "type": "function", "function": {"name": "", "arguments": ""}}
                    )
                    if getattr(tc_delta, "id", None):
                        entry["id"] = tc_delta.id
                    fn = getattr(tc_delta, "function", None)
                    if fn is not None:
                        if getattr(fn, "name", None):
                            entry["function"]["name"] += fn.name
                        if getattr(fn, "arguments", None):
                            entry["function"]["arguments"] += fn.arguments
        finally:
            close_fn = getattr(stream, "close", None)
            if close_fn is not None:
                try:
                    res = close_fn()
                    if asyncio.iscoroutine(res):
                        await res
                except Exception:
                    logger.debug("Error closing LLM stream for turn %s", turn_id, exc_info=True)

        if usage is not None:
            lp = self.metrics_log_path or (Path(x) if (x := os.getenv("LLM_METRICS_LOG_PATH")) else None)
            if lp is not None:
                lp.parent.mkdir(parents=True, exist_ok=True)
                with lp.open("a", encoding="utf-8") as f:
                    f.write(_dumps({"turn_id": turn_id, "step_idx": step_idx, "model": self._get_model(), **_extract_usage_metrics(usage), "ttft_ms": ttft_ms}) + "\n")

        if cancel_event.is_set():
            raise _TurnCancelled()
        full_text = "".join(content_parts)
        tool_calls = [tool_calls_by_idx[i] for i in sorted(tool_calls_by_idx)]
        for i, tc in enumerate(tool_calls):
            if not tc["id"]:
                tc["id"] = f"call_{turn_id}_{step_idx}_{i}"
        return (full_text if full_text or not tool_calls else None), tool_calls

    async def _run_single_tool(self, turn_id: str, step_idx: int, tc: dict[str, Any], cancel_event: asyncio.Event) -> _ToolOutcome:
        tc_id, name, raw_args = tc["id"], tc["function"]["name"], tc["function"].get("arguments", "")
        try:
            parsed_args: Any = json.loads(raw_args) if raw_args else {}
        except json.JSONDecodeError:
            parsed_args = raw_args
        await self._append_event(
            turn_id,
            "tool_start",
            {"tool_call_id": tc_id, "name": name, "step_idx": step_idx, "arguments": parsed_args},
        )
        try:
            result = await asyncio.wait_for(
                dispatch_tool(name, raw_args, turn_id=turn_id, step_idx=step_idx, tool_call_id=tc_id),
                timeout=self.tool_timeout,
            )
        except asyncio.CancelledError:
            raise
        except asyncio.TimeoutError:
            return await self._record_tool_fail(
                turn_id, step_idx, tc_id, name, "error", f"Tool '{name}' timed out after {self.tool_timeout}s."
            )
        except Exception as exc:
            return await self._record_tool_fail(
                turn_id, step_idx, tc_id, name, "error", str(exc) or exc.__class__.__name__
            )

        if cancel_event.is_set():
            raise asyncio.CancelledError()

        await self._append_event(
            turn_id,
            "tool_done",
            {"tool_call_id": tc_id, "name": name, "step_idx": step_idx, "status": "success", "output": result},
        )
        return _ToolOutcome(tool_call_id=tc_id, name=name, status="success", content_json=_dumps(result))

    async def _run_tools_concurrently(
        self, active: _ActiveTurn, step_idx: int, tool_calls: list[dict[str, Any]]
    ) -> list[_ToolOutcome]:
        """Run all tool calls concurrently and wait for all futures (or cancel pending ones)."""
        turn_id, cancel_event = active.turn_id, active.cancel_event
        if cancel_event.is_set():
            return [
                await self._record_tool_fail(
                    turn_id, step_idx, tc["id"], tc["function"]["name"], "cancelled", "Tool execution was cancelled by user."
                )
                for tc in tool_calls
            ]

        tasks = [
            asyncio.create_task(self._run_single_tool(turn_id, step_idx, tc, cancel_event), name=f"tool-{turn_id}-{step_idx}-{tc['id']}")
            for tc in tool_calls
        ]
        cancel_task = asyncio.create_task(cancel_event.wait())
        pending: set[asyncio.Task[Any]] = set(tasks)
        try:
            while pending:
                if cancel_event.is_set():
                    for t in pending:
                        t.cancel()
                    await asyncio.gather(*pending, return_exceptions=True)
                    break
                done, _ = await asyncio.wait(pending | {cancel_task}, return_when=asyncio.FIRST_COMPLETED)
                pending -= done
                if cancel_task in done:
                    for t in pending:
                        t.cancel()
                    if pending:
                        await asyncio.gather(*pending, return_exceptions=True)
                    break
        except asyncio.CancelledError:
            for t in tasks:
                if not t.done():
                    t.cancel()
            raise
        finally:
            if not cancel_task.done():
                cancel_task.cancel()
                await asyncio.gather(cancel_task, return_exceptions=True)

        outcomes: list[_ToolOutcome] = []
        for tc, task in zip(tool_calls, tasks):
            tc_id, name = tc["id"], tc["function"]["name"]
            if task.cancelled():
                outcomes.append(
                    await self._record_tool_fail(
                        turn_id, step_idx, tc_id, name, "cancelled", "Tool execution was cancelled by user."
                    )
                )
            elif (exc := task.exception()) is not None:
                outcomes.append(
                    await self._record_tool_fail(
                        turn_id, step_idx, tc_id, name, "error", str(exc) or exc.__class__.__name__
                    )
                )
            else:
                outcomes.append(task.result())
        return outcomes

    async def _run_turn(self, active: _ActiveTurn) -> None:
        turn_id, session_id, cancel_event = active.turn_id, active.session_id, active.cancel_event
        step_idx = 0
        try:
            while True:
                if cancel_event.is_set():
                    raise _TurnCancelled()
                if step_idx >= self.max_steps:
                    await self._finalize_turn(
                        turn_id, "FAILED", "error", {"error": f"Exceeded max_steps ({self.max_steps}).", "step_idx": step_idx}
                    )
                    return

                messages = await self._get_all_messages(session_id)
                content, tool_calls = await self._call_llm_stream(turn_id, step_idx, messages, cancel_event)
                if cancel_event.is_set():
                    raise _TurnCancelled()

                await self.db.execute(
                    "INSERT INTO messages (session_id, turn_id, step_idx, role, content, tool_calls_json) "
                    "VALUES (?, ?, ?, 'assistant', ?, ?);",
                    (session_id, turn_id, step_idx, content, _dumps(tool_calls) if tool_calls else None),
                )

                if not tool_calls:
                    await self._finalize_turn(
                        turn_id, "COMPLETED", "turn_done", {"output": content or "", "step_idx": step_idx, "status": "COMPLETED"}
                    )
                    return

                outcomes = await self._run_tools_concurrently(active, step_idx, tool_calls)
                async with self.db.transaction() as conn:
                    for outcome in outcomes:
                        await conn.execute(
                            "INSERT INTO messages (session_id, turn_id, step_idx, role, content, tool_call_id) "
                            "VALUES (?, ?, ?, 'tool', ?, ?);",
                            (session_id, turn_id, step_idx, outcome.content_json, outcome.tool_call_id),
                        )

                if cancel_event.is_set():
                    raise _TurnCancelled()
                step_idx += 1
        except (_TurnCancelled, asyncio.CancelledError):
            await asyncio.shield(
                self._finalize_turn(turn_id, "CANCELLED", "turn_cancelled", {"status": "CANCELLED", "step_idx": step_idx})
            )
        except asyncio.TimeoutError:
            await self._finalize_turn(
                turn_id, "FAILED", "error", {"error": f"LLM request timed out after {self.llm_timeout}s.", "step_idx": step_idx}
            )
        except Exception as exc:
            logger.exception("Turn %s failed with unexpected error", turn_id)
            await self._finalize_turn(
                turn_id, "FAILED", "error", {"error": str(exc) or exc.__class__.__name__, "step_idx": step_idx}
            )
        finally:
            self._active_turns.pop(turn_id, None)
