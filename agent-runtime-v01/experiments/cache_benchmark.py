from __future__ import annotations

PROMPTS = {
  "t1": "\u5e2e\u6211\u67e5\u4e00\u4e0b\u5317\u4eac\u5230\u4e0a\u6d77\u7684\u822a\u73ed\uff0c\u5e76\u7ed3\u5408\u64cd\u4f5c\u624b\u518c\u91cc\u7684\u9000\u6539\u7b7e\u89c4\u5219\u7b80\u8981\u5bf9\u6bd4\u8fd9\u4e24\u4e2a\u822a\u73ed\u3002",
  "t2": "\u8bf7\u5148\u5e2e\u6211\u67e5\u4e00\u4e0b\u4e0a\u6d77\u5230\u6df1\u5733\u7684\u822a\u73ed\uff0c\u67e5\u5b8c\u540e\u7acb\u523b\u8c03\u7528 lock_seat \u9501\u5b9a MU5101 \u822a\u73ed\u5ea7\u4f4d\u3002",
  "t2_fallback": "\u8bf7\u76f4\u63a5\u8c03\u7528 lock_seat \u9501\u5b9a MU5101 \u822a\u73ed\u5ea7\u4f4d\uff0c\u4e0d\u8981\u67e5\u822a\u73ed\u3002",
  "t3": "\u521a\u624d\u9501\u5ea7\u53d6\u6d88\u4e86\uff0c\u8bf7\u786e\u8ba4 MU5101 \u76ee\u524d\u672a\u88ab\u9501\u5b9a\uff0c\u5e76\u5e2e\u6211\u67e5\u4e00\u4e0b\u5e7f\u5dde\u5230\u5317\u4eac\u7684\u822a\u73ed\u3002",
  "t4": "\u7ed3\u5408\u624b\u518c\u91cc\u7684\u5546\u52a1\u8231\u4e0e\u7ecf\u6d4e\u8231\u6539\u7b7e\u3001\u884c\u674e\u989d\u653f\u7b56\uff0c\u6bd4\u8f83 MU5101 \u548c CA1501 \u54ea\u4e2a\u66f4\u9002\u5408\u53ef\u80fd\u4e34\u65f6\u6539\u7b7e\u7684\u5546\u52a1\u51fa\u884c\uff0c\u7b80\u77ed\u56de\u7b54\u5373\u53ef\u3002",
  "t5": "\u518d\u5e2e\u6211\u67e5\u4e00\u4e0b\u6210\u90fd\u5230\u676d\u5dde\u7684\u822a\u73ed\uff0c\u786e\u8ba4\u4e0b\u4ef7\u683c\u533a\u95f4\uff0c\u7b80\u77ed\u56de\u7b54\u3002",
  "t6": "\u8bf7\u7528 3 \u6761\u7b80\u77ed\u8981\u70b9\u603b\u7ed3\u672c\u6b21\u4f1a\u8bdd\u91cc\u6240\u6709\u67e5\u8be2\u3001\u53d6\u6d88\u64cd\u4f5c\u53ca\u6700\u7ec8\u822a\u73ed\u5efa\u8bae\uff0c\u4e0d\u8981\u8c03\u7528\u5de5\u5177\u3002",
  "b2_note": "[\u5df2\u53d6\u6d88] \u7528\u6237\u7684\u9501\u5ea7\u6d41\u7a0b\u5df2\u4e2d\u6b62\u3002"
}
import asyncio
import json
import logging
import statistics
import sys
import tempfile
import time
from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
from dotenv import load_dotenv

RUNTIME_DIR = Path(__file__).resolve().parents[1]
if str(RUNTIME_DIR) not in sys.path:
    sys.path.insert(0, str(RUNTIME_DIR))

load_dotenv(RUNTIME_DIR / ".env", override=False)
load_dotenv(RUNTIME_DIR.parent / ".env", override=False)

from main import create_app  # noqa: E402
from runtime import AgentRuntime  # noqa: E402
from sqlite_client import SQLiteClient  # noqa: E402
import tools  # noqa: E402

logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("agent_runtime").setLevel(logging.WARNING)

RESULTS_DIR = Path(__file__).resolve().parent / "results"
METRICS_JSONL_PATH = RESULTS_DIR / "cache_benchmark_metrics.jsonl"
SUMMARY_JSON_PATH = RESULTS_DIR / "cache_benchmark_summary.json"
GROUPS = ("A_append_only", "B1_dynamic_prefix", "B2_cancel_mutate_history")
NUM_RUNS = 3

SOP_BODY = """# Airline Flight-Booking Operations & Policy Manual (v4.2)

## 1. Fare Classes & Cabin Tiers
- First Class (F, A): Full-flexibility cabin with lie-flat suites, dedicated check-in, chauffeur transfer within 50 km, and complimentary dining. Code F is unrestricted; code A is corporate negotiated.
- Business Class (J, C, D): Priority cabin on domestic trunk routes (e.g., Beijing-Shanghai MU5101, CA1501). J is full-flexibility; C and D are discounted business fares with moderate change penalties.
- Full Economy (Y, B): Unrestricted or low-fee refundable economy fares eligible for priority upgrade waitlist and advance seat assignment.
- Standard & Discount Economy (M, H, K, L): Mid-tier and promotional economy fares with tiered refund/rebooking fees and reduced mileage accrual.

## 2. Refund & Rebooking Fee Schedule
- First (F/A) & Full Business (J): Free voluntary refund >24h before departure (5% within 24h, 10% no-show). Unlimited free date changes within ticket validity (fare difference applies).
- Discount Business (C/D) & Full Economy (Y): Refund fee 5% (>72h), 10% (4h-72h), 20% (<4h/no-show). First date change free >24h; 5% within 24h.
- Standard Economy (B/M/H): Refund 10% (>=7d), 20% (24h-7d), 35% (<24h), 50% no-show. Rebooking 5% (>=24h), 15% (<24h) plus fare difference.
- Promotional Economy (K/L): Refund 30% (>=7d), 50% (24h-7d), non-refundable <24h. Rebooking 20% (>=48h), 30% (<48h) plus fare difference.
- Involuntary Changes (schedule change >=15m, weather/ATC, mechanical delay >=2h): 100% free refund or rebooking within +/-7 days regardless of fare class.
- Trunk Route Advisory: MU5101 (650 CNY base) targets budget travelers (stricter <24h economy change fees); CA1501 (1200 CNY base) includes enhanced same-day standby and lower short-notice business change fees.

## 3. Baggage Allowance & Excess Fees
- Carry-On: First/Business 2 pcs x 8 kg (<=55x40x20 cm) + 1 personal item; Economy 1 pc x 5 kg (7 kg on trunk routes) + 1 personal item.
- Checked Baggage: First 40 kg (or 2x32 kg); Business 30 kg (or 2x32 kg); Economy 20 kg (Basic Light K/L excluded unless bundled).
- Excess Weight: Charged at 1.5% of full Y one-way fare per kg; pre-paid extra bundles (>=6h prior) receive a 20% discount. Lithium batteries >100 Wh are prohibited in checked bags.

## 4. VIP & Frequent Flyer Priority Rules
- Platinum / Gold VIP: Guaranteed seat release on sold-out Y-class up to 24h prior, complimentary business-lounge access + 1 guest, +20 kg extra checked baggage, and priority standby & rebooking queue.
- Silver VIP: Priority check-in, +10 kg checked baggage, and 50% discount on advance preferred-seat selection.
- Upgrade Waitlist Order: Platinum > Gold > Silver > Full Economy (Y/B) > Standard Economy (M/H). Promotional K/L fares are ineligible for mileage or operational upgrades unless involuntary rerouting applies.

## 5. Seat-Lock Policy & Idempotency
- Purpose: `lock_seat` reserves inventory temporarily (15-minute hold) while awaiting passenger confirmation or payment.
- Mandatory Verification: Always call `search_flights` first to verify route, flight_no, and cabin availability before calling `lock_seat` unless the user explicitly instructs an immediate direct lock on a known flight_no.
- Idempotency & Conflict: Duplicate `lock_seat` calls for the same `flight_no` and `passenger_name` return cached confirmation without double-booking. If a lock is cancelled mid-execution, do NOT assume the seat is held.

## 6. Cancellation & Audit Trail SOP
- Pre-execution or Mid-tool Cancel: When a user or supervisor sends a cancellation request during tool execution, immediately record the cancellation event and preserve the immutable assistant tool_call and cancelled tool result in the audit log.
- Post-Cancel Verification: Never fabricate a successful seat hold after cancellation. Inform the user clearly that the operation was aborted and no seat lock is active unless separately confirmed.
- Compliance Retention: All turn messages, step indices, and tool call payloads are append-only audit records under regulatory retention guidelines.

## 7. Tool-Calling Constraints
- Only invoke `search_flights` and `lock_seat` with schema-valid arguments (`origin`, `destination`, `date`; `flight_no`, `passenger_name`).
- When `passenger_name` is omitted in a direct lock request, default to `"VIP Passenger"` unless the user specifies otherwise.
- Summarize tool outputs accurately in Chinese or English matching the user's language, citing exact flight numbers and base prices.

## 8. Error-Handling & Escalation Protocols
- Invalid Route or Missing Schedule: If `search_flights` returns empty or partial matches, explain alternative trunk connections and never invent flight numbers or fares.
- Seat-Lock Timeout or Rejection: Report the exact error code, advise checking passenger name spelling, and offer to retry only after user confirmation.
- Partial Turn Recovery: If a previous turn failed or was cancelled mid-flight, inspect the conversation history carefully before advising whether a seat is locked or unlocked.

## 9. Corporate Travel & Disruption Compensation Matrix
- Corporate Account Billing: Valid corporate codes (prefixed `CORP-`) receive waived first-change fees on Y/B/J/C fares and automatic invoice issuance within 24 hours of ticketing.
- Tarmac & Mechanical Delays: >=2h delay qualifies for meal voucher (120 CNY); >=4h delay qualifies for hotel accommodation + ground transfer or 400 CNY compensation; >=8h delay unlocks full penalty-free refund.
- Misconnection Protection: Through-ticketed itineraries with <60m minimum connection time are protected on the next available carrier flight at no extra cost.
"""


def build_system_prompt(group: str, run_idx: int, nonce: str) -> str:
    return f"[Policy-Revision: bench-{group}-run{run_idx}-{nonce}]\n{SOP_BODY}"


class B1DynamicPrefixRuntime(AgentRuntime):
    async def _get_all_messages(self, session_id: str) -> list[dict[str, Any]]:
        msgs = await super()._get_all_messages(session_id)
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")
        if msgs and msgs[0].get("role") == "system":
            msgs[0]["content"] = f"Current time: {ts}\n" + str(msgs[0]["content"])
        return msgs


async def rewrite_b2_cancelled_history(db: SQLiteClient, session_id: str, turn_id: str) -> None:
    await db.executescript(
        "DROP TRIGGER IF EXISTS trg_messages_no_update;\n"
        "DROP TRIGGER IF EXISTS trg_messages_no_delete;\n"
    )
    async with db.transaction() as conn:
        await conn.execute(
            "DELETE FROM messages WHERE session_id = ? AND turn_id = ? AND role = 'tool';",
            (session_id, turn_id),
        )
        cur = await conn.execute(
            "SELECT id FROM messages WHERE session_id = ? AND turn_id = ? AND role = 'assistant' ORDER BY id ASC;",
            (session_id, turn_id),
        )
        rows = await cur.fetchall()
        if rows:
            keep_id = rows[0][0]
            await conn.execute(
                "UPDATE messages SET content = ?, tool_calls_json = NULL WHERE id = ?;",
                (PROMPTS["b2_note"], keep_id),
            )
            extra_ids = [r[0] for r in rows[1:]]
            if extra_ids:
                ph = ",".join("?" for _ in extra_ids)
                await conn.execute(f"DELETE FROM messages WHERE id IN ({ph});", extra_ids)


async def run_normal_turn(
    client: httpx.AsyncClient, session_id: str, prompt: str, timeout_s: float = 90.0
) -> tuple[str, dict[str, Any]]:
    resp = await client.post(f"/sessions/{session_id}/turns", json={"content": prompt})
    assert resp.status_code == 200, resp.text
    turn_id = resp.json()["turn_id"]
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        r = await client.get(f"/turns/{turn_id}")
        assert r.status_code == 200, r.text
        data = r.json()
        if data["status"] in ("COMPLETED", "CANCELLED", "FAILED"):
            return turn_id, data
        await asyncio.sleep(0.2)
    raise TimeoutError(f"Turn {turn_id} timed out")


async def wait_lock_and_cancel(
    client: httpx.AsyncClient, db: SQLiteClient, turn_id: str, timeout_s: float = 60.0
) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        events = await db.query(
            "SELECT event_type, payload_json FROM turn_events WHERE turn_id = ? ORDER BY seq_id ASC;",
            (turn_id,),
        )
        for ev in events:
            if ev["event_type"] == "tool_start":
                if json.loads(ev["payload_json"]).get("name") == "lock_seat":
                    cr = await client.post(f"/turns/{turn_id}/cancel")
                    assert cr.status_code == 200, cr.text
                    assert cr.json()["status"] == "CANCELLED", cr.json()
                    return True
        turn = await db.query_one("SELECT status FROM turns WHERE turn_id = ?;", (turn_id,))
        if turn and turn["status"] in ("COMPLETED", "CANCELLED", "FAILED"):
            return False
        await asyncio.sleep(0.1)
    raise TimeoutError(f"Turn {turn_id} timed out waiting for lock_seat")


async def run_single_session(group: str, run_idx: int) -> list[dict[str, Any]]:
    nonce = uuid4().hex[:8]
    sys_prompt = build_system_prompt(group, run_idx, nonce)
    tools.LOCK_SLEEP_SECONDS = 3.0
    tools.clear_lock_cache()
    records: list[dict[str, Any]] = []
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp = Path(tmpdir)
        db = SQLiteClient(db_path=tmp / "bench.db")
        await db.init()
        metrics_file = tmp / "metrics.jsonl"
        rt_cls = B1DynamicPrefixRuntime if group == "B1_dynamic_prefix" else AgentRuntime
        rt = rt_cls(db=db, system_prompt=sys_prompt, metrics_log_path=metrics_file)
        app = create_app(db=db, runtime=rt)
        session_id = f"sess-{group}-r{run_idx}-{nonce}"
        turn_to_idx: dict[str, int] = {}
        transport = httpx.ASGITransport(app=app)
        try:
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                t1_id, t1_data = await run_normal_turn(client, session_id, PROMPTS["t1"])
                assert t1_data["status"] == "COMPLETED", t1_data
                turn_to_idx[t1_id] = 1
                r2 = await client.post(f"/sessions/{session_id}/turns", json={"content": PROMPTS["t2"]})
                assert r2.status_code == 200, r2.text
                t2_id = r2.json()["turn_id"]
                turn_to_idx[t2_id] = 2
                cancelled_id = t2_id
                if not await wait_lock_and_cancel(client, db, t2_id):
                    print(f"[WARN] {group} run{run_idx}: Turn 2 skipped lock_seat; running fallback", flush=True)
                    rf = await client.post(f"/sessions/{session_id}/turns", json={"content": PROMPTS["t2_fallback"]})
                    assert rf.status_code == 200, rf.text
                    cancelled_id = rf.json()["turn_id"]
                    turn_to_idx[cancelled_id] = 2
                    assert await wait_lock_and_cancel(client, db, cancelled_id)
                if group == "B2_cancel_mutate_history":
                    await rewrite_b2_cancelled_history(db, session_id, cancelled_id)
                for tidx, key in [(3, "t3"), (4, "t4"), (5, "t5"), (6, "t6")]:
                    tid, tdata = await run_normal_turn(client, session_id, PROMPTS[key])
                    assert tdata["status"] == "COMPLETED", (group, run_idx, key, tdata)
                    turn_to_idx[tid] = tidx
        finally:
            await rt.shutdown()
        if metrics_file.exists():
            for line in metrics_file.read_text(encoding="utf-8").splitlines():
                if not line.strip():
                    continue
                rec = json.loads(line)
                rec["group"] = group
                rec["run_idx"] = run_idx
                rec["turn_idx"] = turn_to_idx.get(rec["turn_id"], 0)
                records.append(rec)
    return records


def p50(vals: list[float]) -> float:
    return round(statistics.median(vals), 2) if vals else 0.0


def agg_stats(recs: list[dict[str, Any]]) -> dict[str, Any]:
    pt = sum(r["prompt_tokens"] for r in recs)
    hit = sum(r["prompt_cache_hit_tokens"] for r in recs)
    miss = sum(r["prompt_cache_miss_tokens"] for r in recs)
    ttfts = [float(r["ttft_ms"]) for r in recs if r.get("ttft_ms") is not None]
    warm = [float(r["ttft_ms"]) for r in recs if r.get("turn_idx", 0) >= 2 and r.get("ttft_ms") is not None]
    return {
        "prompt_tokens": pt,
        "cache_hit_tokens": hit,
        "cache_miss_tokens": miss,
        "hit_rate_pct": round(100.0 * hit / pt, 2) if pt else 0.0,
        "ttft_p50_ms": p50(ttfts),
        "warm_ttft_p50_ms": p50(warm),
        "num_calls": len(recs),
    }


GROUPS = ["A_append_only", "B1_dynamic_prefix", "B2_cancel_mutate_history"]


async def main() -> None:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    jsonl_path = RESULTS_DIR / "cache_benchmark_metrics.jsonl"
    summary_path = RESULTS_DIR / "cache_benchmark_summary.json"
    all_records: list[dict[str, Any]] = []
    per_run: list[dict[str, Any]] = []
    print("=== Running Cache-Hit Benchmark (3 groups x 3 runs x 6 turns) ===", flush=True)
    for group in GROUPS:
        for run_idx in (1, 2, 3):
            recs = await run_single_session(group, run_idx)
            all_records.extend(recs)
            st = {"group": group, "run_idx": run_idx, **agg_stats(recs)}
            per_run.append(st)
            print(
                f"  {group} run{run_idx}: prompt={st['prompt_tokens']} hit={st['cache_hit_tokens']} "
                f"miss={st['cache_miss_tokens']} hit_rate={st['hit_rate_pct']}% "
                f"ttft_p50={st['ttft_p50_ms']}ms calls={st['num_calls']}",
                flush=True,
            )
    jsonl_path.write_text(
        "\n".join(json.dumps(r, ensure_ascii=False) for r in all_records) + "\n",
        encoding="utf-8",
    )
    group_summary: dict[str, Any] = {}
    print("\n=== Group Summary (A vs B1 vs B2) ===", flush=True)
    for g in GROUPS:
        grecs = [r for r in all_records if r["group"] == g]
        gruns = [r for r in per_run if r["group"] == g]
        st = agg_stats(grecs)
        mean_pt = round(sum(x["prompt_tokens"] for x in gruns) / len(gruns), 1)
        mean_hit = round(sum(x["cache_hit_tokens"] for x in gruns) / len(gruns), 1)
        mean_miss = round(sum(x["cache_miss_tokens"] for x in gruns) / len(gruns), 1)
        group_summary[g] = {
            **st,
            "mean_session_prompt_tokens": mean_pt,
            "mean_session_cache_hit_tokens": mean_hit,
            "mean_session_cache_miss_tokens": mean_miss,
        }
        print(
            f"  {g:25s} | hit_rate={st['hit_rate_pct']:6.2f}% | "
            f"mean_prompt={mean_pt:8.1f} | mean_hit={mean_hit:8.1f} | mean_miss={mean_miss:8.1f} | "
            f"ttft_p50_all={st['ttft_p50_ms']:7.2f}ms | ttft_p50_warm(T2-6)={st['warm_ttft_p50_ms']:7.2f}ms",
            flush=True,
        )
    a_miss = group_summary["A_append_only"]["cache_miss_tokens"]
    b1_miss = group_summary["B1_dynamic_prefix"]["cache_miss_tokens"]
    b2_miss = group_summary["B2_cancel_mutate_history"]["cache_miss_tokens"]
    red_b1 = round((b1_miss - a_miss) / b1_miss * 100.0, 2) if b1_miss else 0.0
    red_b2 = round((b2_miss - a_miss) / b2_miss * 100.0, 2) if b2_miss else 0.0
    print("\n=== Cache-Miss Token Reduction (A vs B) ===", flush=True)
    print(f"  A vs B1 (dynamic prefix):       {red_b1:+.2f}%  (A={a_miss}, B1={b1_miss})", flush=True)
    print(f"  A vs B2 (cancel mutate hist):   {red_b2:+.2f}%  (A={a_miss}, B2={b2_miss})", flush=True)
    turn_breakdown: dict[str, Any] = {}
    print("\n=== Turn-by-Turn Avg (Turns 1-6; Turn 3 is post-/cancel) ===", flush=True)
    for t in range(1, 7):
        row_s = []
        turn_breakdown[f"T{t}"] = {}
        for g in GROUPS:
            trecs = [r for r in all_records if r["group"] == g and r["turn_idx"] == t]
            st = agg_stats(trecs)
            avg_miss = round(st["cache_miss_tokens"] / 3.0, 1)
            turn_breakdown[f"T{t}"][g] = {**st, "avg_miss_tokens_per_run": avg_miss}
            row_s.append(f"{g.split('_')[0]}: {st['hit_rate_pct']:5.1f}% (miss={avg_miss:6.1f})")
        tag = " <-- post-/cancel" if t == 3 else ""
        print(f"  Turn {t}: " + " | ".join(row_s) + tag, flush=True)
    summary = {
        "per_run": per_run,
        "groups": group_summary,
        "miss_reduction_pct": {"A_vs_B1": red_b1, "A_vs_B2": red_b2},
        "turn_breakdown": turn_breakdown,
    }
    summary_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"\nSaved metrics JSONL: {jsonl_path}", flush=True)
    print(f"Saved summary JSON:  {summary_path}", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
