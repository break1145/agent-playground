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
