from __future__ import annotations

import asyncio
import copy
import json
import sqlite3
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable
from uuid import uuid4

import httpx
import pytest

RUNTIME_DIR = Path(__file__).resolve().parent.parent
if str(RUNTIME_DIR) not in sys.path:
    sys.path.insert(0, str(RUNTIME_DIR))

import tools  # noqa: E402
from main import create_app  # noqa: E402
from runtime import AgentRuntime  # noqa: E402
from sqlite_client import SQLiteClient  # noqa: E402


class StreamingASGITransport(httpx.ASGITransport):
    """ASGITransport subclass that streams SSE chunks live and sends http.disconnect on close."""

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        if not request.url.path.endswith("/stream"):
            return await super().handle_async_request(request)

        req_body = await request.aread()
        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": request.method,
            "headers": [(k.lower(), v) for k, v in request.headers.raw],
            "scheme": request.url.scheme,
            "path": request.url.path,
            "raw_path": request.url.raw_path.split(b"?")[0],
            "query_string": request.url.query,
            "server": (request.url.host, request.url.port or 80),
            "client": ("127.0.0.1", 123),
            "root_path": self.root_path,
        }
        body_sent = False
        disconnect_event = asyncio.Event()
        start_future: asyncio.Future[tuple[int, list[tuple[bytes, bytes]]]] = (
            asyncio.get_running_loop().create_future()
        )
        chunk_queue: asyncio.Queue[bytes | BaseException | None] = asyncio.Queue()

        async def receive() -> dict[str, Any]:
            nonlocal body_sent
            if not body_sent:
                body_sent = True
                return {"type": "http.request", "body": req_body, "more_body": False}
            await disconnect_event.wait()
            return {"type": "http.disconnect"}

        async def send(message: dict[str, Any]) -> None:
            msg_type = message["type"]
            if msg_type == "http.response.start":
                if not start_future.done():
                    start_future.set_result((message["status"], message.get("headers", [])))
            elif msg_type == "http.response.body":
                data = message.get("body", b"")
                if data:
                    await chunk_queue.put(data)
                if not message.get("more_body", False):
                    await chunk_queue.put(None)

        async def _run_app() -> None:
            try:
                await self.app(scope, receive, send)
            except BaseException as exc:
                if not start_future.done():
                    start_future.set_exception(exc)
                await chunk_queue.put(exc)
            finally:
                await chunk_queue.put(None)

        app_task = asyncio.create_task(_run_app())
        status_code, raw_headers = await start_future

        class _LiveStream(httpx.AsyncByteStream):
            async def __aiter__(self) -> Any:
                while True:
                    item = await chunk_queue.get()
                    if item is None:
                        break
                    if isinstance(item, BaseException):
                        raise item
                    yield item

            async def aclose(self) -> None:
                disconnect_event.set()
                if not app_task.done():
                    app_task.cancel()
                    await asyncio.gather(app_task, return_exceptions=True)

        return httpx.Response(status_code=status_code, headers=raw_headers, stream=_LiveStream())


class FakeLLMProtocolError(Exception):
    """Simulated upstream HTTP 400 error when tool_call_id pairing protocol is violated."""

    def __init__(self, message: str, status_code: int = 400) -> None:
        self.status_code = status_code
        super().__init__(f"HTTP {status_code}: {message}")


def validate_messages_protocol(messages: list[dict[str, Any]]) -> None:
    """Strictly verify OpenAI/DeepSeek tool_call_id pairing rules on outbound messages."""
    pending_tool_ids: set[str] = set()
    for idx, msg in enumerate(messages):
        role = msg.get("role")
        if pending_tool_ids:
            if role != "tool":
                raise FakeLLMProtocolError(
                    f"Message[{idx}] has role={role!r} while tool_call_ids "
                    f"{sorted(pending_tool_ids)} remain unanswered."
                )
            tc_id = msg.get("tool_call_id")
            if not tc_id or tc_id not in pending_tool_ids:
                raise FakeLLMProtocolError(
                    f"Message[{idx}] has unexpected/duplicate tool_call_id={tc_id!r}; "
                    f"pending={sorted(pending_tool_ids)}."
                )
            pending_tool_ids.remove(tc_id)
            continue

        if role == "tool":
            raise FakeLLMProtocolError(
                f"Message[{idx}] is an orphan role='tool' (tool_call_id={msg.get('tool_call_id')!r}) "
                "with no preceding assistant.tool_calls."
            )

        if role == "assistant" and msg.get("tool_calls"):
            for tc in msg["tool_calls"]:
                tc_id = tc.get("id")
                if not tc_id:
                    raise FakeLLMProtocolError(f"Message[{idx}] assistant.tool_calls entry missing id.")
                if tc_id in pending_tool_ids:
                    raise FakeLLMProtocolError(f"Message[{idx}] duplicate tool_call_id={tc_id!r}.")
                pending_tool_ids.add(tc_id)

    if pending_tool_ids:
        raise FakeLLMProtocolError(
            f"Conversation ended with unanswered tool_call_ids: {sorted(pending_tool_ids)}."
        )


class _FakeAsyncStream:
    """Async streaming response emitting fragmented delta.tool_calls and delta.content chunks."""

    def __init__(
        self,
        *,
        content: str = "",
        tool_calls: list[dict[str, Any]] | None = None,
        chunk_delay: float = 0.0,
    ) -> None:
        self._chunks: list[Any] = []
        self._chunk_delay = chunk_delay
        self._idx = 0
        self.closed = False

        if content:
            step = 4
            for i in range(0, len(content), step):
                piece = content[i : i + step]
                delta = SimpleNamespace(content=piece, tool_calls=None)
                self._chunks.append(SimpleNamespace(choices=[SimpleNamespace(delta=delta)]))

        for tc_idx, tc in enumerate(tool_calls or []):
            tc_id = tc["id"]
            fn_name = tc["function"]["name"]
            fn_args = tc["function"]["arguments"]
            name_mid = max(1, len(fn_name) // 2)
            args_mid = len(fn_args) // 2

            # Fragment 1: id + first half of function name
            d1 = SimpleNamespace(
                content=None,
                tool_calls=[
                    SimpleNamespace(
                        index=tc_idx,
                        id=tc_id,
                        function=SimpleNamespace(name=fn_name[:name_mid], arguments=""),
                    )
                ],
            )
            # Fragment 2: second half of function name + first half of arguments
            d2 = SimpleNamespace(
                content=None,
                tool_calls=[
                    SimpleNamespace(
                        index=tc_idx,
                        id=None,
                        function=SimpleNamespace(name=fn_name[name_mid:], arguments=fn_args[:args_mid]),
                    )
                ],
            )
            # Fragment 3: second half of arguments
            d3 = SimpleNamespace(
                content=None,
                tool_calls=[
                    SimpleNamespace(
                        index=tc_idx,
                        id=None,
                        function=SimpleNamespace(name="", arguments=fn_args[args_mid:]),
                    )
                ],
            )
            self._chunks.extend(
                [
                    SimpleNamespace(choices=[SimpleNamespace(delta=d1)]),
                    SimpleNamespace(choices=[SimpleNamespace(delta=d2)]),
                    SimpleNamespace(choices=[SimpleNamespace(delta=d3)]),
                ]
            )

    def __aiter__(self) -> _FakeAsyncStream:
        return self

    async def __anext__(self) -> Any:
        if self._idx >= len(self._chunks):
            raise StopAsyncIteration
        if self._chunk_delay > 0:
            await asyncio.sleep(self._chunk_delay)
        else:
            await asyncio.sleep(0)
        chunk = self._chunks[self._idx]
        self._idx += 1
        return chunk

    async def close(self) -> None:
        self.closed = True


class FakeLLMClient:
    """Controllable streaming fake AsyncOpenAI client with strict protocol checks."""

    def __init__(self, scripted_responses: list[dict[str, Any]], *, strict_protocol: bool = True) -> None:
        self._script = list(scripted_responses)
        self._strict_protocol = strict_protocol
        self.seen_requests: list[list[dict[str, Any]]] = []
        self.chat = SimpleNamespace(completions=SimpleNamespace(create=self._create))

    async def _create(self, **kwargs: Any) -> _FakeAsyncStream:
        messages = copy.deepcopy(kwargs["messages"])
        self.seen_requests.append(messages)
        if self._strict_protocol:
            validate_messages_protocol(messages)
        if not self._script:
            raise AssertionError("FakeLLMClient ran out of scripted responses.")
        spec = self._script.pop(0)
        return _FakeAsyncStream(
            content=spec.get("content", ""),
            tool_calls=spec.get("tool_calls"),
            chunk_delay=spec.get("chunk_delay", 0.0),
        )


def _tc(call_id: str, name: str, args: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": call_id,
        "type": "function",
        "function": {"name": name, "arguments": json.dumps(args, ensure_ascii=False)},
    }


# --- Direct raw SQLite audit helpers ---


def _raw_query(db_path: Path, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute(sql, params).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def audit_messages_raw(db_path: Path, session_id: str) -> list[dict[str, Any]]:
    """Directly query raw SQLite messages table and assert strict 1-to-1 tool_call_id pairing."""
    rows = _raw_query(
        db_path,
        "SELECT id, session_id, turn_id, step_idx, role, content, tool_calls_json, tool_call_id, created_at "
        "FROM messages WHERE session_id = ? ORDER BY id ASC;",
        (session_id,),
    )
    assert rows, f"No messages found for session_id={session_id}"

    declared_ids: dict[str, int] = {}
    tool_rows_by_id: dict[str, list[dict[str, Any]]] = {}

    pending_ids: set[str] = set()
    for row in rows:
        role = row["role"]
        if pending_ids:
            assert role == "tool", (
                f"Expected role='tool' to close pending tool_call_ids {sorted(pending_ids)}, "
                f"but saw row id={row['id']} role={role!r} (turn={row['turn_id']})."
            )
            tc_id = row["tool_call_id"]
            assert tc_id in pending_ids, (
                f"Unexpected tool_call_id={tc_id!r} at message id={row['id']}; "
                f"expected one of {sorted(pending_ids)}."
            )
            pending_ids.remove(tc_id)
            tool_rows_by_id.setdefault(tc_id, []).append(row)
            continue

        assert role != "tool", (
            f"Stray role='tool' row id={row['id']} (tool_call_id={row['tool_call_id']!r}) "
            "without preceding assistant.tool_calls."
        )

        if role == "assistant" and row["tool_calls_json"]:
            tool_calls = json.loads(row["tool_calls_json"])
            for tc in tool_calls:
                tc_id = tc["id"]
                assert tc_id not in declared_ids, f"Duplicate declared tool_call_id={tc_id!r}"
                declared_ids[tc_id] = row["id"]
                pending_ids.add(tc_id)

    assert not pending_ids, f"Orphan tool_call_ids without matching role='tool' rows: {sorted(pending_ids)}"

    for tc_id, assistant_row_id in declared_ids.items():
        matched = tool_rows_by_id.get(tc_id, [])
        assert len(matched) == 1, f"tool_call_id={tc_id!r} expected 1 role='tool' row, found {len(matched)}"
        assert matched[0]["id"] > assistant_row_id, (
            f"role='tool' row id={matched[0]['id']} did not follow assistant row id={assistant_row_id}"
        )

    return rows


def audit_turn_events_raw(
    db_path: Path,
    turn_id: str,
    *,
    sse_events: list[dict[str, Any]] | None = None,
    expected_terminal_event: str | None = None,
) -> list[dict[str, Any]]:
    """Directly query raw SQLite turn_events table and assert strict seq_id continuity."""
    rows = _raw_query(
        db_path,
        "SELECT seq_id, turn_id, event_type, payload_json FROM turn_events WHERE turn_id = ? ORDER BY seq_id ASC;",
        (turn_id,),
    )
    assert rows, f"No turn_events found for turn_id={turn_id}"

    seq_ids = [r["seq_id"] for r in rows]
    assert len(seq_ids) == len(set(seq_ids)), f"Duplicate seq_ids in turn_events: {seq_ids}"
    for prev_id, next_id in zip(seq_ids, seq_ids[1:]):
        assert next_id == prev_id + 1, f"Non-consecutive seq_ids for turn {turn_id}: {seq_ids}"

    terminal_types = {"turn_done", "turn_cancelled", "error"}
    for r in rows[:-1]:
        assert r["event_type"] not in terminal_types, (
            f"Terminal event {r['event_type']!r} appeared before final row (seq_id={r['seq_id']})."
        )
    assert rows[-1]["event_type"] in terminal_types, (
        f"Last event for turn {turn_id} is not terminal: {rows[-1]['event_type']!r}"
    )
    if expected_terminal_event is not None:
        assert rows[-1]["event_type"] == expected_terminal_event, (
            f"Expected terminal event {expected_terminal_event!r}, got {rows[-1]['event_type']!r}"
        )

    if sse_events is not None:
        sse_ids = [ev["id"] for ev in sse_events]
        sse_types = [ev["event"] for ev in sse_events]
        assert sse_ids == seq_ids, f"SSE seq_ids {sse_ids} != DB seq_ids {seq_ids}"
        assert sse_types == [r["event_type"] for r in rows], (
            f"SSE event types {sse_types} != DB event types {[r['event_type'] for r in rows]}"
        )

    return rows


def assert_append_only_triggers_active(db_path: Path) -> None:
    """Confirm schema.sql append-only triggers reject UPDATE and DELETE on messages."""
    conn = sqlite3.connect(db_path)
    try:
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn.execute("UPDATE messages SET content = 'tampered' WHERE id = (SELECT MIN(id) FROM messages);")
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn.execute("DELETE FROM messages WHERE id = (SELECT MIN(id) FROM messages);")
    finally:
        conn.close()


async def read_sse_events(
    client: httpx.AsyncClient,
    turn_id: str,
    *,
    last_event_id: int | None = None,
    stop_on: Callable[[dict[str, Any]], bool] | None = None,
) -> list[dict[str, Any]]:
    headers = {"Accept": "text/event-stream"}
    if last_event_id is not None:
        headers["Last-Event-ID"] = str(last_event_id)

    events: list[dict[str, Any]] = []
    cur_id: int | None = None
    cur_event = ""
    data_lines: list[str] = []

    def _flush() -> dict[str, Any] | None:
        nonlocal cur_id, cur_event, data_lines
        if not cur_event and not data_lines:
            return None
        assert cur_id is not None, "SSE frame missing id"
        ev = {
            "id": cur_id,
            "event": cur_event,
            "data": json.loads("\n".join(data_lines)) if data_lines else {},
        }
        events.append(ev)
        cur_id = None
        cur_event = ""
        data_lines = []
        return ev

    async with client.stream("GET", f"/turns/{turn_id}/stream", headers=headers) as resp:
        assert resp.status_code == 200
        assert "text/event-stream" in resp.headers.get("content-type", "")
        async for line in resp.aiter_lines():
            if line == "":
                ev = _flush()
                if ev is not None and stop_on is not None and stop_on(ev):
                    break
            elif line.startswith(":"):
                continue
            elif line.startswith("id:"):
                cur_id = int(line[3:].strip())
            elif line.startswith("event:"):
                cur_event = line[6:].strip()
            elif line.startswith("data:"):
                data_lines.append(line[5:].lstrip(" "))
        if stop_on is None:
            _flush()

    return events


@pytest.fixture(autouse=True)
def _clean_lock_cache() -> Any:
    tools.clear_lock_cache()
    yield
    tools.clear_lock_cache()


# =============================================================================
# Case 2: SSE Disconnect & Resume (Last-Event-ID)
# =============================================================================


def test_case_2_sse_disconnect_and_resume(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async def _run() -> None:
        db_path = tmp_path / "case2.db"
        db = SQLiteClient(db_path=db_path)
        await db.init()

        lock_started = asyncio.Event()
        release_lock = asyncio.Event()
        real_lock_seat = tools.lock_seat

        async def controlled_lock_seat(flight_no: str, *, idempotency_key: str) -> dict[str, Any]:
            lock_started.set()
            await release_lock.wait()
            return await real_lock_seat(flight_no=flight_no, idempotency_key=idempotency_key)

        monkeypatch.setattr(tools, "LOCK_SLEEP_SECONDS", 0.0)
        monkeypatch.setattr(tools, "lock_seat", controlled_lock_seat)

        fake_llm = FakeLLMClient(
            [
                {
                    "tool_calls": [
                        _tc("call_case2_search", "search_flights", {"origin": "Beijing", "dest": "Shanghai"})
                    ]
                },
                {"tool_calls": [_tc("call_case2_lock", "lock_seat", {"flight_no": "MU5101"})]},
                {"content": "已完成 MU5101 锁座，票价 650 CNY。"},
            ]
        )
        rt = AgentRuntime(db=db, llm_client=fake_llm, model="fake-deepseek")
        app = create_app(db=db, runtime=rt)
        session_id = f"sess-case2-{uuid4().hex[:8]}"

        transport = StreamingASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            resp = await client.post(f"/sessions/{session_id}/turns", json={"content": "帮我查并锁定 MU5101"})
            assert resp.status_code == 200
            turn_id = resp.json()["turn_id"]

            # Part 1: stream until tool_start(lock_seat), then actively disconnect.
            part1 = await read_sse_events(
                client,
                turn_id,
                stop_on=lambda ev: ev["event"] == "tool_start" and ev["data"].get("name") == "lock_seat",
            )
            assert part1[-1]["event"] == "tool_start"
            assert part1[-1]["data"]["name"] == "lock_seat"
            assert not any(ev["event"] == "tool_done" and ev["data"].get("name") == "lock_seat" for ev in part1)
            last_event_id = part1[-1]["id"]

            # Allow background lock_seat to complete while client is disconnected.
            await asyncio.wait_for(lock_started.wait(), timeout=2.0)
            assert (await client.get(f"/turns/{turn_id}")).json()["status"] == "RUNNING"
            release_lock.set()
            await asyncio.wait_for(rt.wait_for_turn(turn_id), timeout=5.0)

            turn_resp = await client.get(f"/turns/{turn_id}")
            assert turn_resp.status_code == 200
            assert turn_resp.json()["status"] == "COMPLETED"

            # Part 2: reconnect with Last-Event-ID and receive all remaining events.
            part2 = await read_sse_events(client, turn_id, last_event_id=last_event_id)

        assert part2, "Expected remaining events after Last-Event-ID reconnect"
        lock_done_events = [
            ev for ev in part2 if ev["event"] == "tool_done" and ev["data"].get("name") == "lock_seat"
        ]
        assert len(lock_done_events) == 1
        assert lock_done_events[0]["data"]["output"]["status"] == "locked"
        assert lock_done_events[0]["data"]["output"]["flight_no"] == "MU5101"

        reconstructed_text = "".join(ev["data"]["delta"] for ev in part2 if ev["event"] == "text_delta")
        assert reconstructed_text == "已完成 MU5101 锁座，票价 650 CNY。"
        assert part2[-1]["event"] == "turn_done"

        # Raw SQLite verification: 1-to-1 tool pairing + strictly consecutive gapless SSE seq_ids.
        audit_messages_raw(db_path, session_id)
        audit_turn_events_raw(db_path, turn_id, sse_events=part1 + part2, expected_terminal_event="turn_done")

    asyncio.run(_run())


# =============================================================================
# Case 3: Mid-tool Cancel + Strict Protocol Validity on Turn 2
# =============================================================================


def test_case_3_cancel_mid_tool_and_protocol_validity(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async def _run() -> None:
        db_path = tmp_path / "case3.db"
        db = SQLiteClient(db_path=db_path)
        await db.init()

        lock_started = asyncio.Event()
        never_finish = asyncio.Event()

        async def cancellable_lock_seat(flight_no: str, *, idempotency_key: str) -> dict[str, Any]:
            lock_started.set()
            await never_finish.wait()
            return {"status": "locked", "flight_no": flight_no, "idempotency_key": idempotency_key}

        monkeypatch.setattr(tools, "lock_seat", cancellable_lock_seat)

        fake_llm = FakeLLMClient(
            [
                {"tool_calls": [_tc("call_case3_lock", "lock_seat", {"flight_no": "MU5101"})]},
                {"content": "好的，锁座已取消，我们可以重新选择航班。"},
            ],
            strict_protocol=True,
        )
        rt = AgentRuntime(db=db, llm_client=fake_llm, model="fake-deepseek")
        app = create_app(db=db, runtime=rt)
        session_id = f"sess-case3-{uuid4().hex[:8]}"

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            # Turn 1: enters lock_seat and gets cancelled mid-flight.
            r1 = await client.post(f"/sessions/{session_id}/turns", json={"content": "锁定 MU5101"})
            assert r1.status_code == 200
            turn1_id = r1.json()["turn_id"]

            await asyncio.wait_for(lock_started.wait(), timeout=2.0)

            cancel_resp = await client.post(f"/turns/{turn1_id}/cancel")
            assert cancel_resp.status_code == 200
            await asyncio.wait_for(rt.wait_for_turn(turn1_id), timeout=5.0)

            turn1_row = _raw_query(db_path, "SELECT status FROM turns WHERE turn_id = ?;", (turn1_id,))[0]
            assert turn1_row["status"] == "CANCELLED"

            # Snapshot Turn 1 assistant row before Turn 2 starts.
            assistant_before = _raw_query(
                db_path,
                "SELECT id, content, tool_calls_json, created_at FROM messages "
                "WHERE turn_id = ? AND role = 'assistant';",
                (turn1_id,),
            )
            assert len(assistant_before) == 1

            # Turn 2 on the same session_id: strict FakeLLMClient will raise 400 if any tool_call_id is unpaired.
            r2 = await client.post(f"/sessions/{session_id}/turns", json={"content": "算了，换个方案"})
            assert r2.status_code == 200
            turn2_id = r2.json()["turn_id"]
            await asyncio.wait_for(rt.wait_for_turn(turn2_id), timeout=5.0)

            turn2_info = (await client.get(f"/turns/{turn2_id}")).json()
            assert turn2_info["status"] == "COMPLETED"
            assert turn2_info["output"] == "好的，锁座已取消，我们可以重新选择航班。"

        # Confirm FakeLLMClient was invoked for Turn 2 with the full paired history.
        assert len(fake_llm.seen_requests) == 2
        turn2_messages = fake_llm.seen_requests[1]
        tool_msgs = [m for m in turn2_messages if m["role"] == "tool"]
        assert [m["tool_call_id"] for m in tool_msgs] == ["call_case3_lock"]

        # Confirm Turn 1 assistant row was never modified & append-only triggers are enforced.
        assistant_after = _raw_query(
            db_path,
            "SELECT id, content, tool_calls_json, created_at FROM messages "
            "WHERE turn_id = ? AND role = 'assistant';",
            (turn1_id,),
        )
        assert assistant_after == assistant_before
        assert_append_only_triggers_active(db_path)

        audit_messages_raw(db_path, session_id)
        audit_turn_events_raw(db_path, turn1_id, expected_terminal_event="turn_cancelled")
        audit_turn_events_raw(db_path, turn2_id, expected_terminal_event="turn_done")

    asyncio.run(_run())


# =============================================================================
# Case 4: Crash Recovery (recover_stale_turns)
# =============================================================================


def test_case_4_crash_recovery_and_new_turn(tmp_path: Path) -> None:
    async def _run() -> None:
        db_path = tmp_path / "case4.db"
        db = SQLiteClient(db_path=db_path)
        await db.init()

        session_id = f"sess-case4-{uuid4().hex[:8]}"
        stale_turn_id = f"turn-stale-{uuid4().hex[:8]}"
        dangling_tc = _tc("call_case4_orphan", "lock_seat", {"flight_no": "MU5101"})

        # Simulate a process crash (kill -9) leaving a RUNNING turn and dangling assistant(tool_calls).
        conn = sqlite3.connect(db_path)
        try:
            conn.execute(
                "INSERT INTO turns (turn_id, session_id, status) VALUES (?, ?, 'RUNNING');",
                (stale_turn_id, session_id),
            )
            conn.execute(
                "INSERT INTO messages (session_id, turn_id, step_idx, role, content) "
                "VALUES (?, ?, 0, 'user', '帮我锁定 MU5101');",
                (session_id, stale_turn_id),
            )
            conn.execute(
                "INSERT INTO messages (session_id, turn_id, step_idx, role, content, tool_calls_json) "
                "VALUES (?, ?, 0, 'assistant', NULL, ?);",
                (session_id, stale_turn_id, json.dumps([dangling_tc], ensure_ascii=False)),
            )
            conn.execute(
                "INSERT INTO turn_events (turn_id, event_type, payload_json) VALUES (?, 'tool_start', ?);",
                (
                    stale_turn_id,
                    json.dumps(
                        {
                            "tool_call_id": "call_case4_orphan",
                            "name": "lock_seat",
                            "step_idx": 0,
                            "arguments": {"flight_no": "MU5101"},
                        },
                        ensure_ascii=False,
                    ),
                ),
            )
            conn.commit()
        finally:
            conn.close()

        # Brand-new runtime recovers stale turns on startup.
        fake_llm = FakeLLMClient([{"content": "上次服务重启导致锁座中断，现在可以重新为您办理。"}], strict_protocol=True)
        rt = AgentRuntime(db=db, llm_client=fake_llm, model="fake-deepseek")
        recovered = await rt.recover_stale_turns()
        assert recovered == [stale_turn_id]

        stale_row = _raw_query(db_path, "SELECT status FROM turns WHERE turn_id = ?;", (stale_turn_id,))[0]
        assert stale_row["status"] == "FAILED"
        audit_messages_raw(db_path, session_id)
        stale_events = audit_turn_events_raw(db_path, stale_turn_id, expected_terminal_event="error")
        assert [e["event_type"] for e in stale_events] == ["tool_start", "tool_fail", "error"]

        # Same session_id must now accept a new Turn cleanly without 409 or protocol 400.
        app = create_app(db=db, runtime=rt)
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            r2 = await client.post(f"/sessions/{session_id}/turns", json={"content": "刚刚怎么断了？"})
            assert r2.status_code == 200
            turn2_id = r2.json()["turn_id"]
            await asyncio.wait_for(rt.wait_for_turn(turn2_id), timeout=5.0)
            turn2_info = (await client.get(f"/turns/{turn2_id}")).json()
            assert turn2_info["status"] == "COMPLETED"

        assert len(fake_llm.seen_requests) == 1
        audit_messages_raw(db_path, session_id)
        audit_turn_events_raw(db_path, turn2_id, expected_terminal_event="turn_done")

    asyncio.run(_run())


# =============================================================================
# Case 5: 0ms Follow-up Turn Immediately After /cancel (Must Not Return HTTP 409)
# =============================================================================


def test_case_5_zero_ms_turn_after_cancel_no_409(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async def _run() -> None:
        db_path = tmp_path / "case5.db"
        db = SQLiteClient(db_path=db_path)
        await db.init()

        lock_started = asyncio.Event()
        never_finish = asyncio.Event()

        async def cancellable_lock_seat(flight_no: str, *, idempotency_key: str) -> dict[str, Any]:
            lock_started.set()
            await never_finish.wait()
            return {"status": "locked", "flight_no": flight_no, "idempotency_key": idempotency_key}

        monkeypatch.setattr(tools, "lock_seat", cancellable_lock_seat)

        fake_llm = FakeLLMClient(
            [
                {"tool_calls": [_tc("call_case5_lock", "lock_seat", {"flight_no": "MU5101"})]},
                {"content": "第 2 轮已立即启动并完成。"},
            ],
            strict_protocol=True,
        )
        rt = AgentRuntime(db=db, llm_client=fake_llm, model="fake-deepseek")
        app = create_app(db=db, runtime=rt)
        session_id = f"sess-case5-{uuid4().hex[:8]}"

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            r1 = await client.post(f"/sessions/{session_id}/turns", json={"content": "锁定 MU5101"})
            assert r1.status_code == 200
            turn1_id = r1.json()["turn_id"]

            await asyncio.wait_for(lock_started.wait(), timeout=2.0)

            cancel_resp = await client.post(f"/turns/{turn1_id}/cancel")
            assert cancel_resp.status_code == 200

            # Strictly 0ms after /cancel returns (NO sleep, NO wait_for_turn):
            r2 = await client.post(f"/sessions/{session_id}/turns", json={"content": "立刻发第 2 轮"})
            assert r2.status_code == 200, (
                f"Expected HTTP 200 on 0ms follow-up turn after /cancel, got {r2.status_code}: {r2.text}"
            )
            turn2_id = r2.json()["turn_id"]

            await asyncio.wait_for(rt.wait_for_turn(turn2_id), timeout=5.0)
            turn1_info = (await client.get(f"/turns/{turn1_id}")).json()
            turn2_info = (await client.get(f"/turns/{turn2_id}")).json()
            assert turn1_info["status"] == "CANCELLED"
            assert turn2_info["status"] == "COMPLETED"

        assert len(fake_llm.seen_requests) == 2
        audit_messages_raw(db_path, session_id)
        audit_turn_events_raw(db_path, turn1_id, expected_terminal_event="turn_cancelled")
        audit_turn_events_raw(db_path, turn2_id, expected_terminal_event="turn_done")

    asyncio.run(_run())


# =============================================================================
# Case 6: Forced Shutdown Cancellation (shutdown timeout -> t.cancel()) No Orphan
# =============================================================================


def test_case_6_shutdown_force_cancel_no_orphan_tool_call(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _run() -> None:
        db_path = tmp_path / "case6.db"
        db = SQLiteClient(db_path=db_path)
        await db.init()

        lock_started = asyncio.Event()

        async def stubborn_lock_seat(flight_no: str, *, idempotency_key: str) -> dict[str, Any]:
            lock_started.set()
            try:
                await asyncio.sleep(10.0)
            except asyncio.CancelledError:
                # Slow cleanup (> shutdown timeout=0.1s) forces shutdown() to trigger t.cancel() on active.task.
                await asyncio.sleep(0.3)
                raise
            return {"status": "locked", "flight_no": flight_no, "idempotency_key": idempotency_key}

        monkeypatch.setattr(tools, "lock_seat", stubborn_lock_seat)

        fake_llm = FakeLLMClient(
            [
                {"tool_calls": [_tc("call_case6_stubborn", "lock_seat", {"flight_no": "MU5101"})]},
                {"content": "服务重启后会话上下文完好。"},
            ],
            strict_protocol=True,
        )
        rt = AgentRuntime(db=db, llm_client=fake_llm, model="fake-deepseek")
        app = create_app(db=db, runtime=rt)
        session_id = f"sess-case6-{uuid4().hex[:8]}"

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            r1 = await client.post(f"/sessions/{session_id}/turns", json={"content": "锁定 MU5101"})
            assert r1.status_code == 200
            turn1_id = r1.json()["turn_id"]

            await asyncio.wait_for(lock_started.wait(), timeout=2.0)

            # Triggers internal t.cancel() because stubborn_lock_seat does not exit within 0.1s.
            await rt.shutdown(timeout=0.1)

        # Give any cancelled background coroutine a brief moment to settle.
        await asyncio.sleep(0.05)

        turn1_row = _raw_query(db_path, "SELECT status FROM turns WHERE turn_id = ?;", (turn1_id,))[0]
        assert turn1_row["status"] == "CANCELLED"

        # Must NOT leave any orphan tool_call_id in raw SQLite messages table!
        audit_messages_raw(db_path, session_id)
        audit_turn_events_raw(db_path, turn1_id, expected_terminal_event="turn_cancelled")

        # Verify a subsequent Turn on the same session passes strict LLM protocol checks.
        rt2 = AgentRuntime(db=db, llm_client=fake_llm, model="fake-deepseek")
        app2 = create_app(db=db, runtime=rt2)
        transport2 = httpx.ASGITransport(app=app2)
        async with httpx.AsyncClient(transport=transport2, base_url="http://testserver") as client2:
            r2 = await client2.post(f"/sessions/{session_id}/turns", json={"content": "继续对话"})
            assert r2.status_code == 200
            turn2_id = r2.json()["turn_id"]
            await asyncio.wait_for(rt2.wait_for_turn(turn2_id), timeout=5.0)
            assert (await client2.get(f"/turns/{turn2_id}")).json()["status"] == "COMPLETED"

        audit_messages_raw(db_path, session_id)
        audit_turn_events_raw(db_path, turn2_id, expected_terminal_event="turn_done")

    asyncio.run(_run())
