import asyncio
import json
import logging
import sqlite3
import sys
import time
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable
from uuid import uuid4

import httpx

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import tools  # noqa: E402
from main import create_app  # noqa: E402
from runtime import AgentRuntime  # noqa: E402
from sqlite_client import SQLiteClient  # noqa: E402

DB_PATH = Path("/tmp/stress_runtime.db")


class StreamingASGITransport(httpx.ASGITransport):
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
        start_future: asyncio.Future[tuple[int, list[tuple[bytes, bytes]]]] = asyncio.get_running_loop().create_future()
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
    def __init__(self, message: str, status_code: int = 400) -> None:
        self.status_code = status_code
        super().__init__(f"HTTP {status_code}: {message}")


def validate_messages_protocol(messages: list[dict[str, Any]]) -> None:
    pending_tool_ids: set[str] = set()
    for idx, msg in enumerate(messages):
        role = msg.get("role")
        if pending_tool_ids:
            if role != "tool":
                raise FakeLLMProtocolError(f"Message[{idx}] role={role!r} before tool results: {sorted(pending_tool_ids)}")
            tc_id = msg.get("tool_call_id")
            if tc_id not in pending_tool_ids:
                raise FakeLLMProtocolError(f"Message[{idx}] unknown tool_call_id={tc_id!r}")
            pending_tool_ids.remove(tc_id)
            continue
        if role == "tool":
            raise FakeLLMProtocolError(f"Message[{idx}] orphan role='tool' tool_call_id={msg.get('tool_call_id')!r}")
        if role == "assistant" and msg.get("tool_calls"):
            for tc in msg["tool_calls"]:
                tc_id = tc.get("id")
                if not tc_id:
                    raise FakeLLMProtocolError(f"Message[{idx}] tool_calls entry missing id")
                if tc_id in pending_tool_ids:
                    raise FakeLLMProtocolError(f"Message[{idx}] duplicate tool_call_id={tc_id!r}")
                pending_tool_ids.add(tc_id)
    if pending_tool_ids:
        raise FakeLLMProtocolError(f"Unanswered tool_call_ids: {sorted(pending_tool_ids)}")


class _FakeAsyncStream:
    def __init__(self, *, content: str = "", tool_calls: list[dict[str, Any]] | None = None, chunk_delay: float = 0.005) -> None:
        self._chunks: list[Any] = []
        self._chunk_delay = chunk_delay
        self._idx = 0
        self.closed = False
        if content:
            for i in range(0, len(content), 4):
                delta = SimpleNamespace(content=content[i : i + 4], tool_calls=None)
                self._chunks.append(SimpleNamespace(choices=[SimpleNamespace(delta=delta)]))
        for tc_idx, tc in enumerate(tool_calls or []):
            tc_id, fn_name, fn_args = tc["id"], tc["function"]["name"], tc["function"]["arguments"]
            nm, am = max(1, len(fn_name) // 2), len(fn_args) // 2
            d1 = SimpleNamespace(content=None, tool_calls=[SimpleNamespace(index=tc_idx, id=tc_id, function=SimpleNamespace(name=fn_name[:nm], arguments=""))])
            d2 = SimpleNamespace(content=None, tool_calls=[SimpleNamespace(index=tc_idx, id=None, function=SimpleNamespace(name=fn_name[nm:], arguments=fn_args[:am]))])
            d3 = SimpleNamespace(content=None, tool_calls=[SimpleNamespace(index=tc_idx, id=None, function=SimpleNamespace(name="", arguments=fn_args[am:]))])
            for d in (d1, d2, d3):
                self._chunks.append(SimpleNamespace(choices=[SimpleNamespace(delta=d)]))

    def __aiter__(self) -> "_FakeAsyncStream":
        return self

    async def __anext__(self) -> Any:
        if self._idx >= len(self._chunks):
            raise StopAsyncIteration
        await asyncio.sleep(self._chunk_delay)
        chunk = self._chunks[self._idx]
        self._idx += 1
        return chunk

    async def close(self) -> None:
        self.closed = True


def _tc(name: str, args: dict[str, Any]) -> dict[str, Any]:
    return {"id": f"call_{uuid4().hex[:12]}", "type": "function", "function": {"name": name, "arguments": json.dumps(args)}}


class StatelessFakeLLMClient:
    def __init__(self) -> None:
        self.chat = SimpleNamespace(completions=SimpleNamespace(create=self._create))
        self.protocol_400_count = 0
        self.protocol_errors: list[str] = []

    async def _create(self, *, messages: list[dict[str, Any]], **kwargs: Any) -> _FakeAsyncStream:
        try:
            validate_messages_protocol(messages)
        except FakeLLMProtocolError as exc:
            self.protocol_400_count += 1
            self.protocol_errors.append(str(exc))
            raise
        last_u = max(i for i, m in enumerate(messages) if m.get("role") == "user")
        u_text = str(messages[last_u].get("content") or "")
        t_cnt = sum(1 for m in messages[last_u + 1 :] if m.get("role") == "tool")
        if u_text.startswith("[TURN2]"):
            if t_cnt == 0:
                return _FakeAsyncStream(content="Checking", tool_calls=[_tc("search_flights", {"origin": "Shanghai", "dest": "Shenzhen"})])
            return _FakeAsyncStream(content="Shanghai-SZ!")
        if t_cnt == 0:
            return _FakeAsyncStream(content="Checking", tool_calls=[_tc("search_flights", {"origin": "Beijing", "dest": "Shanghai"})])
        if t_cnt == 1:
            return _FakeAsyncStream(content="Lock", tool_calls=[_tc("lock_seat", {"flight_no": "MU5101"})])
        return _FakeAsyncStream(content="Seat locked!")


TERMINAL_EVENTS = {"turn_done", "turn_cancelled", "error"}


async def collect_sse_events(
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
        ev = {"id": cur_id, "event": cur_event, "data": json.loads("\n".join(data_lines)) if data_lines else {}}
        events.append(ev)
        cur_id, cur_event, data_lines = None, "", []
        return ev

    async with client.stream("GET", f"/turns/{turn_id}/stream", headers=headers) as resp:
        assert resp.status_code == 200, f"SSE status {resp.status_code}"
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


class LockExecHandler(logging.Handler):
    def __init__(self, exec_count: Counter[str]) -> None:
        super().__init__(level=logging.INFO)
        self.exec_count = exec_count

    def emit(self, record: logging.LogRecord) -> None:
        if isinstance(record.msg, str) and record.msg.startswith("lock_seat succeeded:"):
            if record.args and len(record.args) >= 2:
                self.exec_count[str(record.args[1])] += 1


class ErrorLogHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.WARNING)
        self.db_locked: list[str] = []
        self.errors: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        msg = self.format(record)
        if "database is locked" in msg.lower():
            self.db_locked.append(msg)
        if record.levelno >= logging.ERROR:
            self.errors.append(f"{record.name}:{record.levelname}:{msg}")


async def run_group1(client: httpx.AsyncClient, idx: int) -> dict[str, Any]:
    sid = f"g1-{idx:02d}"
    r = await client.post(f"/sessions/{sid}/turns", json={"content": "Book Beijing to Shanghai"})
    evs = []
    tid = None
    if r.status_code == 200:
        tid = r.json()["turn_id"]
        evs = await collect_sse_events(client, tid, stop_on=lambda ev: ev["event"] in TERMINAL_EVENTS)
    return {"group": 1, "sid": sid, "turn_id": tid, "post_status": r.status_code, "events": evs}


async def run_group2(client: httpx.AsyncClient, idx: int) -> dict[str, Any]:
    sid = f"g2-{idx:02d}"
    r = await client.post(f"/sessions/{sid}/turns", json={"content": "Book Beijing to Shanghai"})
    if r.status_code != 200:
        return {"group": 2, "sid": sid, "turn_id": None, "post_status": r.status_code, "events": []}
    tid = r.json()["turn_id"]
    target1 = 2 if idx % 2 == 0 else 3
    c1 = 0
    def stop1(ev: dict[str, Any]) -> bool:
        nonlocal c1
        c1 += 1
        return c1 >= target1 or ev["event"] in TERMINAL_EVENTS
    all_evs = await collect_sse_events(client, tid, stop_on=stop1)
    if not all_evs or all_evs[-1]["event"] not in TERMINAL_EVENTS:
        await asyncio.sleep(0.1)
        c2 = 0
        def stop2(ev: dict[str, Any]) -> bool:
            nonlocal c2
            c2 += 1
            return c2 >= 2 or ev["event"] in TERMINAL_EVENTS
        all_evs.extend(await collect_sse_events(client, tid, last_event_id=all_evs[-1]["id"], stop_on=stop2))
    if not all_evs or all_evs[-1]["event"] not in TERMINAL_EVENTS:
        await asyncio.sleep(0.1)
        all_evs.extend(await collect_sse_events(client, tid, last_event_id=all_evs[-1]["id"], stop_on=lambda ev: ev["event"] in TERMINAL_EVENTS))
    return {"group": 2, "sid": sid, "turn_id": tid, "post_status": r.status_code, "events": all_evs}


async def run_group3(client: httpx.AsyncClient, idx: int) -> dict[str, Any]:
    sid = f"g3-{idx:02d}"
    r1 = await client.post(f"/sessions/{sid}/turns", json={"content": "Book Beijing to Shanghai"})
    if r1.status_code != 200:
        return {"group": 3, "sid": sid, "t1": None, "t1_post": r1.status_code}
    t1 = r1.json()["turn_id"]
    evs1 = await collect_sse_events(
        client,
        t1,
        stop_on=lambda ev: (
            (ev["event"] == "tool_start" and ev["data"].get("name") == "lock_seat")
            or ev["event"] in TERMINAL_EVENTS
        ),
    )
    rc = await client.post(f"/turns/{t1}/cancel")
    r2 = await client.post(f"/sessions/{sid}/turns", json={"content": "[TURN2] follow-up"})
    t2 = r2.json()["turn_id"] if r2.status_code == 200 else None
    evs2 = await collect_sse_events(client, t2, stop_on=lambda ev: ev["event"] in TERMINAL_EVENTS) if t2 else []
    return {
        "group": 3,
        "sid": sid,
        "t1": t1,
        "cancel_status": rc.status_code,
        "cancel_body": rc.json() if rc.status_code == 200 else rc.text,
        "t2": t2,
        "t2_post_status": r2.status_code,
        "evs1": evs1,
        "evs2": evs2,
    }


async def run_group4(client: httpx.AsyncClient, idx: int) -> dict[str, Any]:
    sid = f"g4-{idx:02d}"
    r_a, r_b = await asyncio.gather(
        client.post(f"/sessions/{sid}/turns", json={"content": "Book Beijing to Shanghai"}),
        client.post(f"/sessions/{sid}/turns", json={"content": "Book Beijing to Shanghai"}),
    )
    statuses = sorted([r_a.status_code, r_b.status_code])
    win_tid = r_a.json()["turn_id"] if r_a.status_code == 200 else (r_b.json()["turn_id"] if r_b.status_code == 200 else None)
    evs = await collect_sse_events(client, win_tid, stop_on=lambda ev: ev["event"] in TERMINAL_EVENTS) if win_tid else []
    key = f"replay-concurrent-{idx:02d}"
    res3 = await asyncio.gather(
        tools.lock_seat(flight_no="MU5101", idempotency_key=key),
        tools.lock_seat(flight_no="MU5101", idempotency_key=key),
        tools.lock_seat(flight_no="MU5101", idempotency_key=key),
    )
    res4 = await tools.lock_seat(flight_no="MU5101", idempotency_key=key)
    lock_ids = [x.get("lock_id") for x in [*res3, res4]]
    return {
        "group": 4,
        "sid": sid,
        "statuses": statuses,
        "turn_id": win_tid,
        "events": evs,
        "replay_key": key,
        "lock_ids": lock_ids,
    }


def evaluate_assertions(
    db_path: Path,
    g1: list[dict[str, Any]],
    g2: list[dict[str, Any]],
    g3: list[dict[str, Any]],
    g4: list[dict[str, Any]],
    llm: StatelessFakeLLMClient,
    exec_count: Counter[str],
    err_handler: ErrorLogHandler,
    exceptions: list[str],
) -> tuple[list[tuple[str, bool, str]], dict[str, Any]]:
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        # Assertion 1: 0 orphan tool_call_id
        msg_rows = conn.execute(
            "SELECT id, session_id, turn_id, role, tool_calls_json, tool_call_id "
            "FROM messages ORDER BY session_id ASC, id ASC"
        ).fetchall()
        by_sess: dict[str, list[sqlite3.Row]] = {}
        for row in msg_rows:
            by_sess.setdefault(row["session_id"], []).append(row)
        a1_errs: list[str] = []
        for sid, srows in by_sess.items():
            pending: list[str] = []
            for row in srows:
                role = row["role"]
                if pending:
                    if role != "tool" or row["tool_call_id"] not in pending:
                        a1_errs.append(f"{sid}:msg#{row['id']} role={role} tc_id={row['tool_call_id']} pending={pending}")
                        pending.clear()
                    else:
                        pending.remove(row["tool_call_id"])
                    continue
                if role == "tool":
                    a1_errs.append(f"{sid}:msg#{row['id']} orphan tool tc_id={row['tool_call_id']}")
                elif role == "assistant" and row["tool_calls_json"]:
                    tcs = json.loads(row["tool_calls_json"])
                    pending.extend(tc["id"] for tc in tcs)
            if pending:
                a1_errs.append(f"{sid}:unanswered={pending}")
        a1_ok = len(a1_errs) == 0
        a1_msg = f"checked {len(msg_rows)} messages across {len(by_sess)} sessions; errors={len(a1_errs)} {a1_errs[:3]}"
        # Assertion 2: SSE 0 loss, 0 duplicate
        a2_errs: list[str] = []
        sse_checked = 0
        for r in [*g1, *g2]:
            tid = r.get("turn_id")
            if not tid:
                a2_errs.append(f"{r['sid']}:missing turn_id post={r.get('post_status')}")
                continue
            sse_checked += 1
            c_ids = [ev["id"] for ev in r["events"]]
            db_ids = [x[0] for x in conn.execute("SELECT seq_id FROM turn_events WHERE turn_id = ? ORDER BY seq_id ASC", (tid,)).fetchall()]
            if c_ids != db_ids or not db_ids or r["events"][-1]["event"] != "turn_done":
                a2_errs.append(f"{r['sid']}:{tid} client={len(c_ids)} db={len(db_ids)} last={r['events'][-1]['event'] if r['events'] else None}")
        a2_ok = len(a2_errs) == 0 and sse_checked == len(g1) + len(g2)
        a2_msg = f"checked {sse_checked} turns (G1+G2); mismatches={len(a2_errs)} {a2_errs[:3]}"

        # Assertion 3: 0 accidental 409 / 400, 0 leftover RUNNING
        g3_bad = [r["sid"] for r in g3 if r.get("t2_post_status") != 200]
        g4_bad = [r["sid"] for r in g4 if r.get("statuses") != [200, 409]]
        running_cnt = conn.execute("SELECT COUNT(*) FROM turns WHERE status = 'RUNNING'").fetchone()[0]
        a3_ok = not g3_bad and not g4_bad and llm.protocol_400_count == 0 and running_cnt == 0
        a3_msg = f"g3_t2_non200={len(g3_bad)} g4a_bad={len(g4_bad)} proto_400={llm.protocol_400_count} running={running_cnt}"
        # Assertion 4: 100% write tool idempotency
        bad_exec = {k: v for k, v in exec_count.items() if v != 1}
        g4b_bad = [r["replay_key"] for r in g4 if len(set(r["lock_ids"])) != 1 or r["lock_ids"][0] is None]
        a4_ok = len(exec_count) > 0 and not bad_exec and not g4b_bad
        a4_msg = f"unique_keys={len(exec_count)} bad_exec={dict(list(bad_exec.items())[:5])} g4b_bad={g4b_bad[:5]}"

        # Assertion 5: 0 database is locked / SQLite errors
        failed_cnt = conn.execute("SELECT COUNT(*) FROM turns WHERE status = 'FAILED'").fetchone()[0]
        db_locked_cnt = len(err_handler.db_locked) + sum(1 for e in exceptions if "database is locked" in e.lower())
        a5_ok = db_locked_cnt == 0 and failed_cnt == 0 and not exceptions and not err_handler.errors
        a5_msg = f"db_locked={db_locked_cnt} failed_turns={failed_cnt} exceptions={len(exceptions)} log_errors={len(err_handler.errors)} {err_handler.errors[:2]}"

        turns_by_status = dict(conn.execute("SELECT status, COUNT(*) FROM turns GROUP BY status").fetchall())
        stats = {
            "turns_total": sum(turns_by_status.values()),
            "turns_by_status": turns_by_status,
            "events_total": conn.execute("SELECT COUNT(*) FROM turn_events").fetchone()[0],
            "messages_total": len(msg_rows),
        }
        return [
            ("1. 0 orphan tool_call_id", a1_ok, a1_msg),
            ("2. SSE 0 loss / 0 dup", a2_ok, a2_msg),
            ("3. 0 bad 409/400 & 0 RUNNING", a3_ok, a3_msg),
            ("4. 100% write idempotency", a4_ok, a4_msg),
            ("5. 0 db locked / SQLite err", a5_ok, a5_msg),
        ], stats
    finally:
        conn.close()


async def main() -> int:
    for p in (DB_PATH, Path(f"{DB_PATH}-wal"), Path(f"{DB_PATH}-shm")):
        if p.exists():
            p.unlink()
    tools.clear_lock_cache()
    tools.LOCK_SLEEP_SECONDS = 0.25
    exec_count: Counter[str] = Counter()
    tools_logger = logging.getLogger("agent_runtime.tools")
    tools_logger.setLevel(logging.INFO)
    lock_handler = LockExecHandler(exec_count)
    tools_logger.addHandler(lock_handler)
    err_handler = ErrorLogHandler()
    logging.getLogger("agent_runtime.runtime").addHandler(err_handler)
    logging.getLogger("agent_runtime.sqlite").addHandler(err_handler)

    db = SQLiteClient(db_path=DB_PATH)
    await db.init()
    llm = StatelessFakeLLMClient()
    rt = AgentRuntime(db=db, llm_client=llm)
    app = create_app(db=db, runtime=rt)
    transport = StreamingASGITransport(app=app)
    t0 = time.perf_counter()
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver", timeout=30.0) as client:
        tasks = [
            *[run_group1(client, i) for i in range(40)],
            *[run_group2(client, i) for i in range(25)],
            *[run_group3(client, i) for i in range(25)],
            *[run_group4(client, i) for i in range(10)],
        ]
        raw_results = await asyncio.gather(*tasks, return_exceptions=True)
    elapsed = time.perf_counter() - t0
    exceptions = [repr(r) for r in raw_results if isinstance(r, BaseException)]
    rows = [r for r in raw_results if isinstance(r, dict)]
    g1 = [r for r in rows if r["group"] == 1]
    g2 = [r for r in rows if r["group"] == 2]
    g3 = [r for r in rows if r["group"] == 3]
    g4 = [r for r in rows if r["group"] == 4]
    checks, stats = evaluate_assertions(db_path=DB_PATH, g1=g1, g2=g2, g3=g3, g4=g4, llm=llm, exec_count=exec_count, err_handler=err_handler, exceptions=exceptions)
    print(f"=== 100-Session Concurrency Stress Test ===")
    print(f"Elapsed: {elapsed:.2f}s | Turns: {stats['turns_total']} {stats['turns_by_status']} | Events: {stats['events_total']} | Messages: {stats['messages_total']}")
    print(f"Groups: G1={len(g1)} G2={len(g2)} G3={len(g3)} G4={len(g4)} | Exceptions={len(exceptions)} | ExecKeys={len(exec_count)}")
    for name, ok, detail in checks:
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}: {detail}")
    return 0 if all(ok for _, ok, _ in checks) else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
