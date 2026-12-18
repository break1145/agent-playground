from __future__ import annotations

import argparse
import asyncio
import json
import signal
import sys
from uuid import uuid4

import httpx


async def stream_turn(
    client: httpx.AsyncClient,
    base_url: str,
    turn_id: str,
    last_event_id: int = 0,
) -> tuple[int, bool]:
    headers = {"Accept": "text/event-stream"}
    if last_event_id > 0:
        headers["Last-Event-ID"] = str(last_event_id)

    event_id = last_event_id
    event_type = ""
    data_lines: list[str] = []
    printed_text = False
    finished = False

    def flush_event() -> None:
        nonlocal event_id, event_type, data_lines, printed_text, finished
        if not event_type and not data_lines:
            return
        raw_data = "\n".join(data_lines)
        try:
            payload = json.loads(raw_data) if raw_data else {}
        except json.JSONDecodeError:
            payload = {"raw": raw_data}

        if event_type == "text_delta":
            delta = payload.get("delta", "")
            if delta:
                print(delta, end="", flush=True)
                printed_text = True
        elif event_type in {"tool_start", "tool_done", "tool_fail"}:
            if printed_text:
                print()
                printed_text = False
            print(f"[{event_id} {event_type}] {json.dumps(payload, ensure_ascii=False)}", flush=True)
        elif event_type in {"turn_done", "turn_cancelled", "error"}:
            if printed_text:
                print()
                printed_text = False
            elif event_type == "turn_done" and payload.get("output"):
                print(payload["output"], flush=True)
            if event_type != "turn_done":
                print(f"[{event_id} {event_type}] {json.dumps(payload, ensure_ascii=False)}", flush=True)
            finished = True

        event_type = ""
        data_lines = []

    async with client.stream(
        "GET",
        f"{base_url}/turns/{turn_id}/stream",
        headers=headers,
        timeout=None,
    ) as resp:
        resp.raise_for_status()
        async for line in resp.aiter_lines():
            if line == "":
                flush_event()
                if finished:
                    break
            elif line.startswith(":"):
                continue
            elif line.startswith("id:"):
                event_id = int(line[3:].strip())
            elif line.startswith("event:"):
                event_type = line[6:].strip()
            elif line.startswith("data:"):
                data_lines.append(line[5:].lstrip(" "))
        flush_event()

    return event_id, finished


async def _send_cancel(client: httpx.AsyncClient, base_url: str, turn_id: str) -> None:
    try:
        resp = await client.post(f"{base_url}/turns/{turn_id}/cancel", timeout=10.0)
        print(f"\n[cancel -> {resp.status_code}] {resp.text}", flush=True)
    except Exception as exc:
        print(f"\n[cancel error] {exc}", flush=True)


async def run_cli(base_url: str, session_id: str) -> None:
    print(f"Connected to {base_url} | session_id={session_id}")
    print("Type a message and press Enter. Press Ctrl+C while streaming to cancel a turn. Type 'exit' to quit.\n")
    loop = asyncio.get_running_loop()

    async with httpx.AsyncClient() as client:
        while True:
            try:
                user_input = await asyncio.to_thread(input, "You> ")
            except (EOFError, KeyboardInterrupt, asyncio.CancelledError):
                print("\nBye.")
                return

            content = user_input.strip()
            if not content:
                continue
            if content.lower() in {"exit", "quit"}:
                print("Bye.")
                return

            try:
                resp = await client.post(
                    f"{base_url}/sessions/{session_id}/turns",
                    json={"content": content},
                    timeout=15.0,
                )
            except httpx.HTTPError as exc:
                print(f"[request error] {exc}")
                continue

            if resp.status_code != 200:
                print(f"[HTTP {resp.status_code}] {resp.text}")
                continue

            turn_id = resp.json()["turn_id"]
            print(f"Assistant (turn={turn_id})> ", end="", flush=True)
            cancel_sent = False

            def _on_sigint() -> None:
                nonlocal cancel_sent
                if not cancel_sent:
                    cancel_sent = True
                    print("\n[cancelling turn...]", flush=True)
                    asyncio.create_task(_send_cancel(client, base_url, turn_id))

            sigint_installed = False
            try:
                loop.add_signal_handler(signal.SIGINT, _on_sigint)
                sigint_installed = True
            except NotImplementedError:
                pass

            last_id = 0
            try:
                last_id, _ = await stream_turn(client, base_url, turn_id, last_id)
            except (KeyboardInterrupt, asyncio.CancelledError):
                if not cancel_sent:
                    await _send_cancel(client, base_url, turn_id)
            except httpx.HTTPError as exc:
                print(f"\n[stream error] {exc} (resume with Last-Event-ID: {last_id})", flush=True)
            finally:
                if sigint_installed:
                    loop.remove_signal_handler(signal.SIGINT)


def main() -> None:
    parser = argparse.ArgumentParser(description="Interactive CLI client for agent-runtime-v01.")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000", help="Server base URL")
    parser.add_argument("--session-id", default=None, help="Session ID (defaults to a new UUID)")
    args = parser.parse_args()

    session_id = args.session_id or str(uuid4())
    try:
        asyncio.run(run_cli(args.base_url.rstrip("/"), session_id))
    except KeyboardInterrupt:
        sys.exit(0)


if __name__ == "__main__":
    main()
