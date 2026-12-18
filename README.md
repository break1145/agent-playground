# agent-playground

AI Agent Runtime 实验仓库，当前包含基于 **FastAPI + uvicorn + aiosqlite + OpenAI 异步 SDK** 的第一个最小闭环示例 `agent-runtime-v01/`。

## 目录结构

```text
.
├── .devcontainer/devcontainer.json  # Codespaces 自动执行 bash setup.sh
├── .vscode/settings.json            # 默认指向 .venv 解释器并自动激活终端
├── requirements.txt                 # Python 依赖清单
├── setup.sh                         # 幂等环境初始化脚本（支持 --recreate）
└── agent-runtime-v01/
    ├── .env.example                 # LLM 环境变量模板（DeepSeek OpenAI 兼容格式）
    ├── .env                         # 本地私钥文件（已被 .gitignore 忽略，不会提交）
    ├── schema.sql                   # SQLite 三张核心表定义
    ├── sqlite_client.py             # 异步 SQLite 封装与建库入口
    ├── tools.py                     # 内置 Mock 异步工具（search_flights / lock_seat）
    ├── runtime.py                   # 多跳循环、并发工具、SSE 重放、取消与重启恢复
    ├── main.py                      # FastAPI 服务入口
    └── cli.py                       # 极简异步交互客户端
```

## 1. 初始化 Python 环境

在 GitHub Codespaces 中每次新建或 rebuild 会自动运行 `bash setup.sh`；也可以随时手动执行：

```bash
./setup.sh            # 创建/复用 .venv 并安装 requirements.txt
./setup.sh --recreate # 强制重建 .venv
source .venv/bin/activate
```

## 2. 配置 LLM API Key（DeepSeek / OpenAI 兼容）

本项目通过 `AsyncOpenAI` 调用模型，默认配置为 DeepSeek 的 OpenAI 兼容接口（`https://api.deepseek.com`）：

1. 复制模板文件（如尚未创建）：
   ```bash
   cp agent-runtime-v01/.env.example agent-runtime-v01/.env
   ```
2. 前往 [DeepSeek API Keys](https://platform.deepseek.com/api_keys) 创建密钥，并编辑 `agent-runtime-v01/.env` 替换 `OPENAI_API_KEY`：
   ```dotenv
   OPENAI_API_KEY=sk-replace-with-your-deepseek-api-key
   OPENAI_BASE_URL=https://api.deepseek.com
   OPENAI_MODEL=deepseek-flash
   ```
   - `OPENAI_BASE_URL`：OpenAI 兼容地址，DeepSeek 为 `https://api.deepseek.com`（如需切换回 OpenAI 或其他兼容服务，修改此项即可）。
   - `OPENAI_MODEL`：可选 `deepseek-flash`（当前对应 DeepSeek-V4.1-Flash-1214，默认）或 `deepseek-v4-pro`。
   - **加载优先级**：当前 Shell 环境变量 > `agent-runtime-v01/.env` > 仓库根目录 `.env`。
   - **安全提示**：`.gitignore` 已忽略 `.env`，请勿将真实 `sk-...` 提交到 Git。
   - **关于思考模式**：当前 `messages` 表未保存 `reasoning_content`，因此未默认开启 `thinking: {"type": "enabled"}`（多跳 `tool_calls` 场景下开启思考模式需回传 `reasoning_content`）。

## 3. 初始化数据库（可选）

`main.py` 启动时会自动初始化 `agent-runtime-v01/runtime.db`（WAL 模式）；也可以单独执行：

```bash
python agent-runtime-v01/sqlite_client.py
```

包含三张表（定义见 `agent-runtime-v01/schema.sql`）：
- `turns`：记录单轮任务状态（`RUNNING` / `COMPLETED` / `CANCELLED` / `FAILED`），通过部分唯一索引限制同一 `session_id` 同时仅有一个 `RUNNING` turn。
- `messages`：严格 append-only 的上下文消息（`user` / `assistant` / `tool`），带防 `UPDATE` / `DELETE` 触发器。
- `turn_events`：自增 `seq_id` 有序事件流（`text_delta` / `tool_start` / `tool_done` / `tool_fail` / `turn_done` / `turn_cancelled` / `error`），供 SSE 按游标重放。

## 4. 启动与使用

### 启动 HTTP 服务

```bash
python agent-runtime-v01/main.py
```

启动后会自动恢复上次残留的 `RUNNING` turn，并在终端打印自动生成的 `default_session_id`（默认监听 `0.0.0.0:8000`）。

### 使用交互客户端

另开一个终端运行（流式输出期间按 `Ctrl+C` 可向当前 turn 发送取消请求）：

```bash
python agent-runtime-v01/cli.py --session-id <上面打印的session_id>
```

### 使用 HTTP 接口（curl）

- **发起一轮对话**（立即返回 `turn_id`，后台异步执行；同 session 并发返回 `409`）：
  ```bash
  curl -X POST http://127.0.0.1:8000/sessions/<session_id>/turns \
    -H 'Content-Type: application/json' \
    -d '{"content":"查一下北京到上海的航班"}'
  ```
- **订阅 SSE 事件流 / 断线重放**（传 `Last-Event-ID` 补推 `seq_id` 大于该值的事件，默认 `0`）：
  ```bash
  curl -N -H "Last-Event-ID: 0" http://127.0.0.1:8000/turns/<turn_id>/stream
  ```
- **取消运行中的 turn**（已终态幂等返回 `200`）：
  ```bash
  curl -X POST http://127.0.0.1:8000/turns/<turn_id>/cancel
  ```
- **查询 turn 状态与最终输出**：
  ```bash
  curl http://127.0.0.1:8000/turns/<turn_id>
  ```

### 内置 Mock 工具

- `search_flights(origin, dest)`：只读，返回 `MU5101`（650 CNY）和 `CA1501`（1200 CNY）。
- `lock_seat(flight_no)`：写操作，内部固定 `await asyncio.sleep(5)` 并记本地日志，便于测试中途断连与取消；Runtime 自动注入 `idempotency_key = f"{turn_id}:{step_idx}:{tool_call_id}"`（忽略模型传入值），仅在 5 秒锁座成功后缓存结果到内存，重复命中直接返回既有结果。
