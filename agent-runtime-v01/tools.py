from __future__ import annotations

import asyncio
import json
import logging
from typing import Any

logger = logging.getLogger("agent_runtime.tools")

MOCK_FLIGHTS: dict[str, dict[str, Any]] = {
    "MU5101": {"flight_no": "MU5101", "price": 650, "currency": "CNY"},
    "CA1501": {"flight_no": "CA1501", "price": 1200, "currency": "CNY"},
}

LOCK_SLEEP_SECONDS = 5.0

# In-memory idempotency cache for lock_seat (keyed by runtime-injected idempotency_key).
# Populated only after lock_seat finishes successfully (not recorded if cancelled mid-sleep).
_LOCK_IDEMPOTENCY_CACHE: dict[str, dict[str, Any]] = {}
_LOCK_KEY_LOCKS: dict[str, asyncio.Lock] = {}

TOOLS_SCHEMA: list[dict[str, Any]] = [
    {
        "type": "function",
        "function": {
            "name": "search_flights",
            "description": "Search available flights between an origin city and a destination city (read-only).",
            "parameters": {
                "type": "object",
                "properties": {
                    "origin": {"type": "string", "description": "Departure city or airport."},
                    "dest": {"type": "string", "description": "Arrival city or airport."},
                },
                "required": ["origin", "dest"],
                "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "lock_seat",
            "description": "Lock a seat on a specific flight (write operation). Do not pass an idempotency key; the runtime injects it automatically.",
            "parameters": {
                "type": "object",
                "properties": {
                    "flight_no": {"type": "string", "description": "Flight number, e.g. MU5101 or CA1501."},
                },
                "required": ["flight_no"],
                "additionalProperties": False,
            },
        },
    },
]


def make_idempotency_key(turn_id: str, step_idx: int, tool_call_id: str) -> str:
    return f"{turn_id}:{step_idx}:{tool_call_id}"


def clear_lock_cache() -> None:
    """Clear in-memory lock_seat idempotency cache (useful for tests)."""
    _LOCK_IDEMPOTENCY_CACHE.clear()
    _LOCK_KEY_LOCKS.clear()


async def search_flights(origin: str, dest: str) -> dict[str, Any]:
    if not origin or not dest:
        raise ValueError("Both 'origin' and 'dest' must be non-empty strings.")
    return {
        "origin": origin,
        "dest": dest,
        "flights": [
            {"flight_no": "MU5101", "price": 650, "currency": "CNY", "origin": origin, "dest": dest},
            {"flight_no": "CA1501", "price": 1200, "currency": "CNY", "origin": origin, "dest": dest},
        ],
    }


async def lock_seat(flight_no: str, *, idempotency_key: str) -> dict[str, Any]:
    normalized = flight_no.strip().upper()
    if normalized not in MOCK_FLIGHTS:
        raise ValueError(f"Unknown flight_no: {flight_no}")

    cached = _LOCK_IDEMPOTENCY_CACHE.get(idempotency_key)
    if cached is not None:
        logger.info(
            "lock_seat idempotent cache hit: flight_no=%s idempotency_key=%s",
            normalized,
            idempotency_key,
        )
        return dict(cached)

    lock = _LOCK_KEY_LOCKS.setdefault(idempotency_key, asyncio.Lock())
    async with lock:
        cached = _LOCK_IDEMPOTENCY_CACHE.get(idempotency_key)
        if cached is not None:
            logger.info(
                "lock_seat idempotent cache hit: flight_no=%s idempotency_key=%s",
                normalized,
                idempotency_key,
            )
            return dict(cached)

        logger.info(
            "lock_seat started: flight_no=%s idempotency_key=%s (sleeping %.1fs)",
            normalized,
            idempotency_key,
            LOCK_SLEEP_SECONDS,
        )
        await asyncio.sleep(LOCK_SLEEP_SECONDS)

        flight = MOCK_FLIGHTS[normalized]
        result = {
            "status": "locked",
            "flight_no": normalized,
            "price": flight["price"],
            "currency": flight["currency"],
            "idempotency_key": idempotency_key,
            "lock_id": f"lock_{normalized}_{idempotency_key}",
        }
        _LOCK_IDEMPOTENCY_CACHE[idempotency_key] = dict(result)
        logger.info(
            "lock_seat succeeded: flight_no=%s idempotency_key=%s lock_id=%s",
            normalized,
            idempotency_key,
            result["lock_id"],
        )
        _LOCK_KEY_LOCKS.pop(idempotency_key, None)
        return result


async def dispatch_tool(
    name: str,
    raw_arguments: str,
    *,
    turn_id: str,
    step_idx: int,
    tool_call_id: str,
) -> dict[str, Any]:
    """Parse tool arguments, inject deterministic idempotency_key for write tools, and execute."""
    try:
        args = json.loads(raw_arguments) if raw_arguments else {}
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid JSON arguments for tool '{name}': {exc}") from exc

    if not isinstance(args, dict):
        raise ValueError(f"Arguments for tool '{name}' must be a JSON object.")

    if name == "search_flights":
        origin = args.get("origin")
        dest = args.get("dest")
        if not isinstance(origin, str) or not isinstance(dest, str):
            raise ValueError("search_flights requires string 'origin' and 'dest'.")
        return await search_flights(origin=origin, dest=dest)

    if name == "lock_seat":
        # Explicitly ignore any model-supplied idempotency_key; inject deterministic runtime key.
        flight_no = args.get("flight_no")
        if not isinstance(flight_no, str) or not flight_no.strip():
            raise ValueError("lock_seat requires non-empty string 'flight_no'.")
        key = make_idempotency_key(turn_id, step_idx, tool_call_id)
        return await lock_seat(flight_no=flight_no, idempotency_key=key)

    raise ValueError(f"Unknown tool: {name}")
