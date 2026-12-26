# agent-runtime-v01 测试用例与验证报告

## 1. 测试架构

测试文件：`agent-runtime-v01/tests/test_runtime.py`

- **真实 SQLite（临时文件）**：每个用例在 `tmp_path` 创建独立 SQLite 文件并执行 `SQLiteClient.init()`，完整加载 `schema.sql` 中的表结构、部分唯一索引 `idx_turns_one_running_per_session` 以及 `messages` 表防 `UPDATE`/`DELETE` 的 Append-only 触发器。
- **FastAPI ASGI 真实 HTTP/SSE**：基于 `httpx.ASGITransport` 及实时流式子类 `StreamingASGITransport`（支持客户端中途真实 `http.disconnect` 断连）测试完整 HTTP 与 SSE 路由。
- **可控流式 `FakeLLMClient`**：模拟 `delta.tool_calls`（`id` / `name` / `arguments` 多片拼接）与 `delta.content` 分片流式输出，零 Token 成本、毫秒可控；每次请求前执行严格协议校验 `validate_messages_protocol`，发现任意未配对/重复/孤儿 `tool_call_id` 直接抛出模拟 HTTP 400。
- **直查 SQLite 原始表断言**：所有用例均通过 `sqlite3` 直接查询 `messages` 与 `turn_events` 原始表：
  - 每个 `assistant.tool_calls` 中的 `id` 在后续有且仅有一条匹配的 `role='tool'` 行；
  - `turn_events.seq_id` 严格连续、不重不漏，终态事件仅出现在末尾并与 SSE 实收事件一致；
  - 验证 Append-only 触发器阻止对 `messages` 的 `UPDATE`/`DELETE`。

### 运行方式

```bash
source .venv/bin/activate
pip install pytest
pytest -v agent-runtime-v01/tests/test_runtime.py
```

---

## 2. 测试用例清单与先红后绿（Red → Fix → Green）结果

| 用例 | 场景 | 核心断言 | 修复前 (Red) | 修复后 (Green) |
| --- | --- | --- | --- | --- |
| **Case 2** | SSE 断线续传 (`Last-Event-ID`) | 收到 `tool_start(lock_seat)` 后客户端主动断连（后台 Turn 仍为 `RUNNING`），等锁座完成后带 `Last-Event-ID` 重连，收到剩余 `tool_done` / `text_delta` / `turn_done`，合并后 `seq_id` 严格连续不重不漏 | PASSED | PASSED |
| **Case 3** | 中途取消 + 协议合法性校验 | `lock_seat` 执行中途调 `/cancel`，完成后同 `session_id` 发第 2 轮；`FakeLLMClient` 严格校验无未配对 `tool_call_id`（不抛 400），旧 `assistant` 行零修改且 Append-only 触发器生效 | PASSED | PASSED |
| **Case 4** | 崩溃自愈 (`recover_stale_turns`) | 直接向 SQLite 写入 `RUNNING` Turn 与悬空 `assistant(tool_calls)`，新建 `AgentRuntime` 调 `recover_stale_turns()`，状态变 `FAILED`、自动补齐占位 `role='tool'` 行，且同 `session_id` 可正常开新 Turn | PASSED | PASSED |
| **Case 5** | `/cancel` 后 0ms 连发 | `/cancel` 返回后 0ms（无 `sleep`）立刻 `POST /sessions/{id}/turns`，不得返回 HTTP 409，且第 2 轮通过严格协议校验 | **FAILED** (`HTTP 409 Conflict`) | **PASSED** |
| **Case 6** | 外部强杀防孤儿 (`shutdown(timeout=0.1)`) | 模拟超时未退出的工具，触发 `shutdown(timeout=0.1)` 内部 `t.cancel()`，直查 `messages` 绝不残留孤儿 `tool_call_id`，且后续新 Turn 协议合法 | **FAILED** (残留孤儿 `['call_case6_stubborn']`) | **PASSED** |

### 关键修复说明 (`agent-runtime-v01/runtime.py`)

1. **修复 Case 5（`/cancel` 后 0ms 撞 409）**：
   - `request_cancel(turn_id, *, timeout=5.0)` 在触发 `cancel_event.set()` 后，使用 `asyncio.wait_for(asyncio.shield(task), timeout=timeout)` 等待当前 Turn 完成工具取消、补写 `role='tool'` 并将 `turns.status` 落盘为终态后再返回（超时则强制 `task.cancel()` 兜底），避免 0ms 后继请求命中 `idx_turns_one_running_per_session` 返回 409 或读到未提交的孤儿消息。
2. **修复 Case 6（强杀残留孤儿 `tool_call_id`）**：
   - 抽取 `_repair_orphan_tool_calls()`（供 `_finalize_turn()` 与 `recover_stale_turns()` 共用），在 `_finalize_turn()` 的同一 `BEGIN IMMEDIATE` 事务内、状态转为 `CANCELLED`/`FAILED` 时原子补齐所有缺失的 `role='tool'` 占位行与 `tool_fail` 事件；
   - `_run_tools_concurrently()` 捕获 `asyncio.CancelledError` 时取消残留工具子任务；`_run_single_tool()` 在写入 `tool_done` 前校验 `cancel_event.is_set()` 防止滞后事件污染；`_run_turn()` 的取消收尾使用 `asyncio.shield()` 保护。

### 最终单测输出

```text
agent-runtime-v01/tests/test_runtime.py::test_case_2_sse_disconnect_and_resume PASSED [ 20%]
agent-runtime-v01/tests/test_runtime.py::test_case_3_cancel_mid_tool_and_protocol_validity PASSED [ 40%]
agent-runtime-v01/tests/test_runtime.py::test_case_4_crash_recovery_and_new_turn PASSED [ 60%]
agent-runtime-v01/tests/test_runtime.py::test_case_5_zero_ms_turn_after_cancel_no_409 PASSED [ 80%]
agent-runtime-v01/tests/test_runtime.py::test_case_6_shutdown_force_cancel_no_orphan_tool_call PASSED [100%]
============================== 5 passed in 1.45s ===============================
```

---

## 3. 真实 DeepSeek API 端到端验证（Case 3）

- **环境**：`model=deepseek-flash`，`base_url=https://api.deepseek.com`（临时 SQLite 库）
- **流程与结果**：
  1. Turn 1 发起锁座请求，DeepSeek 真实返回 `HTTP 200 OK` 并触发 `lock_seat(MU5101)`（真实 `tool_call_id`：`call_00_tRCWBPW9pKgrFiGXDbWU4126`，进入 5s 执行）。
  2. 中途调用 `POST /turns/{turn1_id}/cancel` 返回 `HTTP 200 OK`（`status: CANCELLED`），SQLite 写入合成消息 `role='tool'`：`{"status": "cancelled", "message": "Tool execution was cancelled by user."}`。
  3. 同 `session_id` 立刻发起 Turn 2，`POST /sessions/{id}/turns` 返回 `HTTP 200 OK`；DeepSeek 上游接口携带完整历史（含合成取消 `role='tool'` 行）返回 **`HTTP 200 OK`**，`status: COMPLETED`，回复：
     > 关于 MU5101 航班的锁座请求已被取消，该航班座位未被锁定。
  4. SQLite 原始表核验：`messages` 5 条记录 1-to-1 完整配对；`turn_events` 的 `seq_id` 为 `1..3`（Turn 1）与 `4..23`（Turn 2），严格连续不重不漏。

---

## 4. 前缀缓存命中对照实验（真实 DeepSeek `deepseek-flash`）

- **实验脚本**：`agent-runtime-v01/experiments/cache_benchmark.py`（基于 `runtime.py` 中 `stream_options={"include_usage": True}` 采集 `prompt_tokens`、`prompt_cache_hit_tokens`、`prompt_cache_miss_tokens` 与 `ttft_ms`）。
- **实验配置**：~1,900-token 固定 System Prompt（含工具 Schema 与操作手册），3 组 × 3 遍 × 6 轮真实对话（每遍头部注入独立 Revision Nonce 保证 100% 冷启动，Turn 2 在 `lock_seat` 执行中途触发 `/cancel`）。
- **汇总结果**：

| 实验组 | 总缓存命中率（3 遍明细） | 均值总输入 Tokens | 均值命中 Tokens | 均值未命中 Tokens（全价） | 未命中削减（A 对比） | TTFT P50（全量 / T2–6 热轮次） |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| **A 组（严格 Append-only）** | **83.40%**（`82.96%` / `83.65%` / `83.63%`） | `30,029.3` | `25,045.3` | `4,984.0` | — | `613.78 ms` / `739.24 ms` |
| **B1 组（动态时间戳前缀）** | **0.00%** | `29,179.7` | `0.0` | `29,179.7` | **-82.92%**（`14,952` vs `87,539`） | `531.42 ms` / `—` |
| **B2 组（Turn 2 `/cancel` 后回删改写历史）** | **82.41%** | `28,905.3` | `23,822.0` | `5,083.3` | **-1.95%** | `665.02 ms` / `922.18 ms` |

- **结论**：
  - 保持 System Prompt 与历史严格 Append-only，使 DeepSeek 前缀缓存命中率稳定在 **83.40%**，未命中全价 Token 较动态时间戳前缀减少 **82.92%**。
  - Turn 2 `/cancel` 后若回删改写历史（B2），命中率降至 **82.41%**，印证了 KV 前缀缓存按最长公共前缀匹配、修改点越靠前破坏半径越大的特性。
- **原始数据**：`agent-runtime-v01/experiments/results/cache_benchmark_metrics.jsonl`、`agent-runtime-v01/experiments/results/cache_benchmark_summary.json`。

---

## 5. 100 并发混合压测与高并发问题修复

- **压测脚本**：`agent-runtime-v01/experiments/stress_test.py`（100 并发 Session：40 正常完成 + 25 SSE 断连重连 2 次 + 25 `lock_seat` 中途 `/cancel` 后 0ms 连发 Turn 2 + 10 同 Session 撞 409 与同 Key 3 并发重放）。
- **首轮未改代码直跑暴露的 2 个真实并发 Bug**：
  1. **`tools.lock_seat` 跨 `await` Check-Then-Act 并发幂等击穿**：`replay-concurrent-00..09` 均实际执行 3 次（预期 1 次）。
     - **修复**（`agent-runtime-v01/tools.py`）：按 `idempotency_key` 增加 `asyncio.Lock` 双重检查（singleflight）。
  2. **SQLite 100 并发写锁争用风暴**：出现 `database is locked` 18 次、`FAILED` Turn 1 个、残留 `RUNNING` Turn 1 个。
     - **修复**（`agent-runtime-v01/sqlite_client.py`）：进程内按 Event Loop 绑定 `asyncio.Lock` 写串行队列 + `asyncio.Semaphore(32)` 读限流 + `PRAGMA synchronous = NORMAL` + `busy_timeout = 15000`。
- **修复后连续两遍验证结果**：
  - **压测耗时与吞吐**：Run 1 `11.15s` / Run 2 `11.21s`；两遍均处理 125 Turns（`100 COMPLETED`、`25 CANCELLED`、`0 FAILED`、`0 RUNNING`）、1,225 Events、675 Messages、85 个唯一幂等 Key。
  - **5 条硬断言 100% 全部 PASS**（连续两遍一致）：
    1. **0 孤儿 `tool_call_id`**：所有 `assistant.tool_calls` 与 `role='tool'` 1-to-1 配对。
    2. **SSE 0 丢失 / 0 重复**：断连重连实收 `seq_id` 与 SQLite `turn_events` 100% 一致。
    3. **0 误撞 409 / 400 与 0 残留 `RUNNING`**：25 个 0ms 续发均返回 200，10 组碰撞精确 `[200, 409]`，`protocol_400_count == 0`。
    4. **写工具 100% 幂等**：85 个 Key 全部满足 `exec_count == 1`。
    5. **0 次 `database is locked` / SQLite 错误**：`db_locked == 0`、`failed_turns == 0`、0 异常。
  - **单测回归**：`pytest -v agent-runtime-v01/tests/test_runtime.py` 原有 5 个用例全部 PASS（`1.80s`）。

