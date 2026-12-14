# Alchemyst AI 实时流式聊天系统 · 技术架构设计

> 本文档是「第一步：需求分析与架构设计」的产出，也是答辩讲解的主线材料。
> 所有协议、字段、状态机与代码一一对应，可对照源码逐条讲解。

---

## 1. 需求 → 实现机制映射（13 项验收点）

| # | 需求 | 实现机制 | 主要代码位置 |
|---|------|----------|--------------|
| 1 | AI 主动发起对话 | 新建/切换到空会话时，服务端自动以 `trigger=greeting` 启动一次流式生成 | `websocket_handler._ensure_greeting()` |
| 2 | 用户发消息 → AI 流式回复 | `message:send` → 落库 → `asyncio.create_task` → 逐块 `ai:chunk` 广播 | `websocket_handler.start_generation()` / `_generate()` |
| 3 | 回复过程中随时插话 | 输入框**永不禁用**，任何时刻都能发 `message:send` | `frontend/app.js` `sendMessage()` |
| 4 | 插话立即取消旧回复 | `task.cancel()` + `await task` 等待 `CancelledError` 收尾完成 | `websocket_handler._cancel_active_locked()` |
| 5 | 保留旧回复已生成部分 | 取消时把该消息的 `content` 原样落库、`status=interrupted`，前端气泡保留并加「已中断」标记 | `_generate()` 的 `except asyncio.CancelledError` 分支 |
| 6 | 依据历史 + 打断位置 + 新输入续答 | 构造上下文时，被打断消息以 `[回复在此处被用户打断]` 标注，并额外注入系统提示 | `ai_service.build_messages()` |
| 7 | 长时间无输入 → AI 主动询问 | 后台 `idle_watcher` 每秒扫描，超时后以 `trigger=idle` 启动生成 | `websocket_handler.idle_watcher()` |
| 8 | 创建/切换多会话 | `session:create` / `session:switch`，按 `session_id` 隔离消息与生成任务 | `database.py` + `ConnectionManager._bindings` / `SessionRuntime.connections` |
| 9 | 完整历史与上下文持久化 | 每条消息（含流式中间态）写 SQLite，重连后从库恢复 | `database.py` / `GET history` |
| 10 | 历史消息滚动查看 | 消息区 `overflow-y:auto` + 智能自动滚动（用户上翻时暂停） | `frontend/style.css` / `app.js` |
| 11 | 消息时间戳 | 服务端 UTC ISO 字符串 + 前端本地化渲染 | `database.now_iso()` / `formatTime()` |
| 12 | 思考/回复状态 | `ai:status` 事件驱动状态机 `thinking → streaming → done/interrupted/idle` | 前端 `setAIStatus()` |
| 13 | 深色模式 | CSS 变量 + `data-theme` + `localStorage` 持久化 | `frontend/style.css` / `toggleTheme()` |

---

## 2. 前后端分层架构图

```mermaid
flowchart TB
    subgraph Browser["浏览器（frontend/）"]
        UI["index.html 结构层<br/>会话列表 / 消息区 / 输入区"]
        CSS["style.css 表现层<br/>CSS 变量 · 深色模式 · 动效"]
        JS["app.js 逻辑层<br/>WS 客户端 · 流式气泡 · 重连"]
        UI --> CSS
        UI --> JS
    end

    subgraph Server["FastAPI 进程（backend/）"]
        MAIN["main.py<br/>应用入口 / 静态托管 / /ws 路由 / lifespan"]
        WSH["websocket_handler.py<br/>ConnectionManager · 任务表 · 插话取消 · 空闲监控"]
        AIS["ai_service.py<br/>服务商预设 · 上下文构造 · SDK 流式 · 降级占位流"]
        DB["database.py<br/>aiosqlite · WAL · CRUD"]
        MAIN --> WSH
        WSH --> AIS
        WSH --> DB
        MAIN --> DB
    end

    subgraph Storage["持久化 / 外部服务"]
        SQLITE[("data/chat.db<br/>sessions · messages")]
        LLM["OpenAI 兼容流式 API<br/>智谱 BigModel / DeepSeek<br/>/chat/completions stream=true"]
        ENV[".env<br/>ZHIPUAI_API_KEY / DEEPSEEK_API_KEY 等"]
    end

    JS <-->|"WebSocket /ws<br/>JSON 双向帧"| MAIN
    DB <--> SQLITE
    AIS <-->|"openai.AsyncOpenAI · SSE"| LLM
    ENV -.->|"python-dotenv 读取"| AIS
    MAIN -.->|"StaticFiles /"| UI
```

**分层原则（答辩要点）**：浏览器只负责渲染与事件，无任何业务判断；服务端是唯一事实来源（single source of truth），负责消息顺序、任务生命周期与持久化。前端即使刷新、断线重连，也能从服务端完整恢复状态。

---

## 3. 目录结构与职责

```
Alchemyst-AI/
├── frontend/
│   ├── index.html      # 三栏布局骨架、状态区、模板
│   ├── style.css       # 主题变量、气泡、动画、响应式
│   └── app.js          # WS 客户端、事件路由、DOM 流式追加
├── backend/
│   ├── __init__.py     # 包标识（保证 `uvicorn backend.main:app` 可导入）
│   ├── main.py         # FastAPI app、lifespan、静态文件、/ws 与 /api/health
│   ├── database.py     # 建表、连接池、全部 SQL（参数化绑定）
│   ├── ai_service.py   # 服务商预设、上下文构造、SDK 真实流式、降级占位流
│   └── websocket_handler.py  # 连接管理、任务取消、空闲主动询问、协议分发
├── data/
│   ├── .gitkeep        # 保证空目录进版本库
│   └── chat.db         # 运行时自动创建的 SQLite 数据库（不入版本库）
├── docs/               # 架构、测试报告、答辩、变更日志、GIF 指南、开发日志
├── scripts/
│   └── smoke_test.py   # 真实 WS 客户端自动化验收脚本
├── .github/workflows/ci.yml  # push 时自动跑同一套端到端验收
├── run.py              # 一键启动（读取 .env 的 HOST/PORT）
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

---

## 4. WebSocket 通信协议（JSON 帧）

连接地址：`ws://<host>/ws`。所有帧为 UTF-8 JSON 文本，顶层必有 `type` 字段；未知类型返回 `error`。

### 4.1 客户端 → 服务端

| type | 字段 | 作用 |
|------|------|------|
| `session:list` | — | 获取全部会话（按更新时间倒序） |
| `session:create` | `title?` | 新建会话；空会话自动触发 AI 问候 |
| `session:switch` | `session_id` | 切换会话，返回全量历史；空会话自动触发问候 |
| `message:send` | `session_id`, `content` | 发送用户消息；若 AI 正在生成，本帧同时是**插话信号** |
| `ping` | — | 心跳/探活 |

### 4.2 服务端 → 客户端

| type | data | 作用 |
|------|------|------|
| `hello` | `mode`, `model`, `idle_timeout`, `server_time` | 连接建立时下发运行模式（API / MOCK），前端显示徽章 |
| `pong` | — | 心跳响应 |
| `session:list` | `sessions[]` | 会话列表 |
| `session:created` | `session{}` | 新会话对象，前端随后自动 switch |
| `history` | `session_id`, `messages[]`, `awaiting_user_reply` | 全量历史（含 `interrupted` 标记的消息）+ 本轮是否已主动询问，供前端同步倒计时 |
| `message:user` | `session_id`, `message{}` | 用户消息回显（服务端分配的 id 与时间戳）；`session_id` 用于前端归属校验 |
| `ai:status` | `session_id`, `message_id`, `status` | `thinking` / `streaming` / `done` / `interrupted` / `idle` |
| `ai:chunk` | `session_id`, `message_id`, `delta` | **一个增量文本块**，前端追加到对应气泡 |
| `ai:done` | `session_id`, `message_id`, `content`, `chunks`, `elapsed_ms` | 正常结束，气泡定稿；v2 额外下发块数与耗时，前端展示「流式 N 块 · X.Xs」作为可讲解的流式证据 |
| `ai:interrupted` | `session_id`, `message_id`, `content` | 被打断，保留已生成部分并标注 |
| `ai:proactive` | `session_id`, `message_id`, `trigger` | AI 主动发起（greeting / idle）的开始信号 |
| `error` | `code`, `message` | 统一错误通道（空消息、会话不存在、上游 API 异常等） |

消息对象结构：
```json
{
  "id": 42,
  "session_id": "b1e6...",
  "role": "ai",
  "content": "你好，我们聊聊……",
  "status": "interrupted",
  "created_at": "2026-12-13T10:22:31.123456+00:00",
  "meta": { "trigger": "greeting", "interrupted_at": 18 }
}
```

---

## 5. 数据库设计

### 5.1 表结构

```sql
CREATE TABLE IF NOT EXISTS sessions (
    id          TEXT PRIMARY KEY,          -- uuid4
    title       TEXT NOT NULL,
    created_at  TEXT NOT NULL,             -- ISO8601 UTC
    updated_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS messages (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,  -- 天然保证同一会话内的严格顺序
    session_id  TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    role        TEXT NOT NULL CHECK (role IN ('user','ai','system')),
    content     TEXT NOT NULL DEFAULT '',
    status      TEXT NOT NULL DEFAULT 'complete',   -- complete | streaming | interrupted
    created_at  TEXT NOT NULL,
    meta        TEXT NOT NULL DEFAULT '{}'         -- JSON：trigger / interrupted_at
);

CREATE INDEX IF NOT EXISTS idx_messages_session_id ON messages(session_id, id);
PRAGMA journal_mode = WAL;   -- 读写并发更友好
PRAGMA foreign_keys = ON;
```

### 5.2 AI 消息状态机

```mermaid
stateDiagram-v2
    [*] --> streaming : 创建占位消息(content="")
    streaming --> streaming : ai:chunk 追加并 UPDATE content
    streaming --> complete : 正常流结束 (ai:done)
    streaming --> interrupted : task.cancel() → CancelledError 收尾 (ai:interrupted)
    complete --> [*]
    interrupted --> [*]
```

- **流式过程中每个 chunk 都会 `UPDATE` 数据库**（而非只在结束时写一次），因此即使进程被强杀，也已保留大部分已生成文本。
- `interrupted` 是业务状态而非删除：历史查询会把它连同 `meta.interrupted_at`（被打断的字符位置）一起返回，供上下文构造使用。
- `AUTOINCREMENT` 的主键是「顺序」的唯一依据，避免多连接并发写导致的时间戳相同而乱序。
- 所有 SQL 均使用 `?` 参数绑定，杜绝 SQL 注入。

---

## 6. 三条核心时序

### 6.1 正常流式回复

```mermaid
sequenceDiagram
    participant U as 用户/前端
    participant W as websocket_handler
    participant D as SQLite
    participant A as ai_service / LLM
    U->>W: message:send {content}
    W->>D: INSERT user 消息
    W-->>U: message:user (回显)
    W->>D: INSERT ai 占位 (status=streaming)
    W->>W: create_task(_generate)
    W-->>U: ai:status thinking
    loop 每个增量
        A-->>W: delta (SSE / 模拟)
        W->>D: UPDATE content += delta
        W-->>U: ai:chunk {delta}
    end
    W->>D: UPDATE status=complete
    W-->>U: ai:done + ai:status done
```

### 6.2 插话与任务取消（本项目最核心的考点）

```mermaid
sequenceDiagram
    participant U as 用户
    participant W as websocket_handler
    participant T as 旧 Task
    participant D as SQLite
    U->>W: message:send "等一下，换个问题"
    Note over W: 获取会话命令锁 rt.lock<br/>（以下整段为同一原子命令）
    W->>D: INSERT 新的 user 消息
    W-->>U: message:user {session_id}
    W->>T: 置 state.cancelled → task.cancel()
    Note over T: await 处抛出 CancelledError，只 raise 不收尾
    W->>W: await task（锁内等待取消点，避免写冲突）
    W->>D: UPDATE 旧消息 status=interrupted, 保留已生成 content
    W-->>U: ai:interrupted + ai:status interrupted
    W->>D: 读取历史（含被标记 interrupted 的旧回复）
    W->>W: 构造新上下文：历史 + 打断位置 + 用户新输入
    W->>T2: create_task(_generate 新任务)
    Note over U,T2: 新回复从「被中断处」自然接续
```

**关键点（务必能讲清楚）**
1. `asyncio.Task` 代表一次 AI 生成；`SessionRuntime.task` 持有当前任务，配合会话命令锁
   `rt.lock` 保证**同一会话同时只有一个生成任务**（v2.7 起没有裸写的 `active_tasks` 全局表）。
2. `task.cancel()` **不会强杀协程**，它只在下一个 `await`（取消点）注入 `CancelledError`。本项目的取消点位于 SSE 读取 / `asyncio.sleep`。
3. 「落库保留 + 广播中断」由**取消发起方**在 `_cancel_active_locked()` 完成，被取消的任务
   只 `raise CancelledError`，不在已取消协程里 `await`（避免二次取消与写冲突）。
4. 必须先 `await` 旧任务收尾再创建新任务，且二者与用户消息落库一起位于**同一个
   `async with rt.lock` 临界区**，否则并发插话会出现「消息落库但没有回复」。
5. 插话不是前端发一个特殊帧，而是**复用 `message:send`** —— 服务端看到「有活跃任务」即判定为插话。协议更简洁，也天然满足「随时插话」。
6. 全项目只有两把锁、固定 `L1 rt.lock → L2 _registry_lock` 顺序；`_generate()` 不取锁。
   完整锁序、竞态清单与 6 项压力测试见 `docs/CONCURRENCY.md`。

### 6.3 空闲主动询问

```mermaid
sequenceDiagram
    participant L as lifespan
    participant W as idle_watcher
    participant S as 状态表
    participant A as AI
    L->>W: 启动时 create_task(idle_watcher)
    loop 每 1 秒
        W->>S: 读取 last_activity / 连接数 / 活跃任务
        alt 超时且有连接且无任务且本轮未问过
            W->>A: start_generation(trigger=idle)
            W-->>S: 置位 awaiting_user_reply 闩锁，本轮不再发问
            A-->>W: 流式询问消息（同样可被插话取消）
        end
    end
```

---

## 7. AI 流式输出原理

### 7.1 真实 API 模式

- `AIService` 按 `PROVIDER_PRESETS` 选择服务商（智谱 BigModel / DeepSeek / 通用别名），
  用 `openai.AsyncOpenAI(base_url=..., api_key=...)` 构造客户端；密钥只在后端进程内。
- 请求 `POST {api_base}/chat/completions`，`stream=True`；SDK 返回 `AsyncStream`，
  底层是 **SSE**：`data: {"choices":[{"delta":{"content":"..."}}]}\n\n`，以 `data: [DONE]` 结束。
- 显式校验响应 `Content-Type` 含 `text/event-stream`：若 `stream=true` 未生效、
  上游直接返回一次性 JSON，抛 `AI_STREAM_UNSUPPORTED`，**绝不把一次性响应伪装成流式**。
- `async for chunk in stream` 每拿到一个非空 `delta.content` 立刻 `yield`；
  `websocket_handler` 立即 `append_message_content()` 落库并广播 `ai:chunk`，一块都不缓存。
- 关键：**不等待完整回复**，端到端延迟从「整段生成时间」降低到「首个 token 时间」。
- `async for` 的 `await` 点即取消点；`finally` 关闭 stream 与 client，
  被 `task.cancel()` 后旧任务不再从网络读到内容，收尾交给取消方（避免旧回复继续发块）。
- `GET /api/models` 由后端用 SDK 查询上游 `/models`，判断配置模型是否真实可用；
  MOCK 模式下明确返回 `checked=false`，不伪造模型列表。

### 7.2 MOCK 降级模式（无密钥时）

- 检测条件：未配置任一服务商 API Key，或任一 `*_MOCK=true`；`mock_reason` 会说明具体原因。
- `hello` 帧下发 `mode: "mock"` 与 `mock_reason`，前端显示「本地模拟 · 未配置 API Key」徽章，
  **绝不冒充真实大模型调用**。
- 降级占位流**只回显输入、轮次与打断位置**，并逐条标注「本地模拟 · 未调用真实模型」，
  不产生任何语义回答。原先按关键词拼装「看似智能答案」的规则逻辑已整体删除。
- 按 3 字符切块 + `await asyncio.sleep(delay)` 逐块 `yield`，复现真实的**时序、取消点、
  增量广播、中断保留**，因此 13 项功能可在无网络、无密钥环境下完整演示与测试。

### 7.3 上下文重建（被打断后如何续答）

```
[system] 你是 Alchemyst AI，正在进行实时文字电话式对话，回复简短口语化。
[历史消息 ... 最近 20 条]
[assistant] 上一条被打断的回复内容 + "[回复在此处被用户打断]"
[system] 上一条回复在「…（片段）」处被用户打断，用户随后说「…」。
         请从打断处自然接续或直接回应用户的新问题，不要重复已经说过的内容。
```
`trigger=idle` 追加「用户沉默较久，请主动简短询问」；`trigger=greeting` 追加「会话刚开始，请主动问候并抛出话题」。

---

## 8. 异常处理矩阵

| 场景 | 处理 | 用户可见反馈 |
|------|------|--------------|
| WS 断开 | `WebSocketDisconnect` 清理连接集合；生成任务与连接解绑，继续跑完并落库 | 前端显示「连接断开 · 正在重连」，指数退避重连 |
| 空消息 / 纯空白 | 校验 `strip()` 后为空则拒绝 | `error: EMPTY_MESSAGE` |
| 超长消息 | 长度上限（默认 2000 字符） | `error: MESSAGE_TOO_LONG` |
| 会话不存在 | 查询返回空 | `error: SESSION_NOT_FOUND` |
| 畸形 JSON / 未知 type | 捕获解析异常 | `error: BAD_FRAME` / `UNKNOWN_TYPE` |
| 上游 API 超时/报错 | `AIService._classify()` 映射为结构化错误码（401 鉴权 / 402 余额 / 429 限流 / 400 模型名 / 5xx / 超时 / 断连 / 非 SSE / 空流），`safe_text()` 脱敏后下发 | `error` 帧含 `code` + 明确描述 + 修复建议；消息标 `interrupted` 且错误码落库（**不静默降级、不伪造成功、不回退假回复**） |
| 广播时某连接已断开 | 单连接 `send_json` 独立 try/except，失败即移除 | 不影响其他标签页 |
| 数据库写入失败 | 事务外的单条语句 + 异常向上抛出 | `error: INTERNAL_ERROR` |
| 用户输入含 HTML | 前端一律 `textContent` 写入 | 不会执行脚本（防 XSS） |

---

## 9. 安全与工程约束

- 密钥只由后端 `python-dotenv` 从 `.env` / 环境变量读取，**代码中无默认值、无硬编码**；
  `.env` 与 `data/*.db` 均在 `.gitignore` 中。`/api/health`、`hello` 帧、`describe()` 均不含密钥字段。
- 所有上游异常经 `safe_text()` 脱敏（`sk-***` / `Bearer ***`）后才进入错误帧、日志与数据库。
- 所有 SQL 参数化绑定；所有用户内容以 `textContent` 渲染。
- `MAX_MESSAGE_LENGTH` 限制输入，避免超大帧拖垮服务。
- 生成任务按 `session_id` 互斥；连接按 `session_id` 分组广播，支持多标签页同步观看同一会话。
- 服务端是唯一状态源：前端不缓存权威消息，重连后以 `history` 为准重建界面。

---

## 10. 已知局限（答辩时主动说明，体现工程判断）

1. 单进程内存状态：多 worker / 多机部署时 `SessionRuntime`、两层锁与 `_bindings` 不共享，需要 Redis 等外部协调（当前定位为教学/考核演示的单机系统）。
2. 空闲判定基于「最后一条用户消息时间」，不做打字状态感知。
3. 上下文取最近 20 条消息，未做 token 预算与长对话摘要压缩。
4. 无用户认证与多租户隔离，会话对本机所有连接可见。
5. MOCK 模式是确定性规则模拟（关键词 / 句式 / 上下文轮次），不具备真实语义理解，仅用于验证链路与交互机制；不同输入会得到不同回复，但内容由本地规则拼装。
