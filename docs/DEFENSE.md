# 答辩讲解材料 · Alchemyst AI

> 使用场景：考核时**打开源码 + 打开本文件**，按 §2 逐个模块讲、按 §3 讲原理、
> 按 §4 回答追问、按 §5 做现场演示。所有说法都能在代码里找到对应行。

---

## 0. 30 秒开场（可直接背）

> "这是一个基于 FastAPI + WebSocket 的实时流式 AI 聊天系统。和常见聊天产品最大的区别是：
> 它像一场**文字电话**——AI 会主动开口、边生成边发送；我在它说话的任何时刻都能插话，
> 服务端会立刻 `cancel()` 掉正在跑的异步生成任务，把**已经说出口的话原样留在聊天记录里**，
> 再把『被打断的位置』和『我的新输入』一起放进下一轮上下文，让 AI 自然接续。
> 所有消息逐块写入 SQLite，断线重连后完整恢复。没有大模型密钥时，系统进入明确标注的
> 本地模拟流式模式，因此全部交互链路都能离线演示和自动化测试。"

---

## 1. 系统全貌：三条数据流

| 流 | 路径 | 一句话 |
|----|------|--------|
| 控制流 | 浏览器 `message:send` → `/ws` → `ConnectionManager` → `asyncio.Task` | 一个 WS 帧驱动一次生成任务 |
| 数据流 | LLM/MOCK `delta` → `ai:chunk` → 前端 `appendDelta()` → 同时 `UPDATE messages` | 每块既上屏又落库 |
| 恢复流 | 断线重连 → `session:list` / `session:switch` → `history` → 前端重建 DOM | 服务端是唯一事实源 |

架构图、协议表、数据库设计、三张时序图见 `docs/ARCHITECTURE.md`（§2 / §4 / §5 / §6）。

---

## 2. 逐模块代码讲解（对着源码讲）

### 2.1 `backend/main.py` — 应用入口（最薄的一层）

| 代码 | 作用 |
|------|------|
| `load_dotenv(ROOT / ".env")` | 从**项目根**加载配置，不依赖启动时的 cwd |
| `db = Database(...)` / `ai = AIService()` / `manager = ConnectionManager(...)` | 进程内单例：一份连接、一份 AI 服务、一张任务注册表 |
| `@asynccontextmanager lifespan` | 启动时 `db.connect()`（建表 + 自检）+ `manager.start()`（空闲监控）；关闭时取消任务、关库 |
| `@app.get("/api/health")` | 无密钥健康检查，返回 `mode` 与会话数，**不泄露密钥** |
| `@app.websocket("/ws")` | 唯一 WS 端点，直接委托 `manager.handle(ws)` |
| `app.mount("/", StaticFiles(...))` | 一个进程同时提供前端静态页与 WS；**必须放在最后注册**，否则会遮蔽 `/ws` |

**讲解话术**："main.py 刻意不写业务逻辑，只负责生命周期和路由。这样启动顺序、资源释放、静态托管三件事一眼能看完，剩下的复杂度都集中在 websocket_handler.py。"

**可能被问**：为什么不用 `uvicorn[standard]`？→ Windows 上 `uvloop` 不适用，改用 `uvicorn` + 显式 `websockets` 依赖，跨平台稳定。

---

### 2.2 `backend/database.py` — 持久化层

| 代码 | 作用 |
|------|------|
| `SCHEMA` | `sessions(id,title,created_at,updated_at)` + `messages(id,session_id,role,content,status,created_at,meta)` + 索引 |
| `PRAGMA journal_mode = WAL` / `foreign_keys = ON` / `busy_timeout` | 流式回复高频 `UPDATE`，WAL 让读写不互相阻塞 |
| `messages.id AUTOINCREMENT` | **消息顺序的唯一依据**（时间戳可能相同），前端与上下文都按它排序 |
| `add_message(..., status="streaming", content="")` | 先插一条空占位行，后续逐块追加 |
| `append_message_content()` | `UPDATE messages SET content = content || ?` —— SQL 层原子追加，避免读-改-写竞态；**每个 chunk 都落库** |
| `finalize_message(id, status, meta)` | 定稿为 `complete` 或 `interrupted`，`meta` 存 `trigger` / `interrupted_at` / `reason` |
| `get_recent_messages(limit)` | 倒序取 N 条再反转，按时间正序交给 LLM |
| `repair_streaming_messages()` | 启动自检：上次进程被强杀残留的 `streaming` 行，有内容→`interrupted`，空内容→删除 |

**讲解话术**："普通做法是把整段回复生成完再一次性写库，但那样一旦被打断就什么都没留下。我们改成流式占位 + 逐块原子追加，所以中断时数据库里天然已经有全部已生成文本，`status` 只要从 `streaming` 改成 `interrupted` 就完成了保留。"

**可能被问**：为什么每个 chunk 都写库不会慢？→ 单次 `UPDATE` 很短，WAL 顺序追加；演示数据量小。生产可改为批量 flush + 定时快照，但会牺牲"强杀不丢字"这个特性。

---

### 2.3 `backend/ai_service.py` — AI 服务与上下文构造

| 代码 | 作用 |
|------|------|
| `AIService.__init__` | `mock = (not api_key) or ALCHEMYST_MOCK`；密钥只从环境变量读，**代码无硬编码** |
| `describe()` | 生成 `hello` 帧的模式信息，**不含 api_key**；MOCK 时附带"未调用任何大模型 API"的说明 |
| `ReplyContext` | 一次生成的输入：历史、`trigger`、用户文本、被打断片段 |
| `build_messages()` | 构造 OpenAI 兼容 `messages`；被打断的 assistant 消息附加 `[回复在此处被用户打断，未完成]`；system 里显式写入打断片段与用户最新输入；`greeting`/`idle` 追加不同引导语 |
| `stream_reply()` | 统一异步生成器入口，调用方永远 `async for delta in ...` |
| `_api_stream()` | `httpx.AsyncClient.stream()` POST `/chat/completions` + `stream:true`，`aiter_lines()` 逐行解析 `data: {...}` 的 `choices[0].delta.content`，遇 `[DONE]` 结束 |
| `_mock_stream()` | 按 3 字符切块 + `await asyncio.sleep(delay)` 逐块 `yield`；**每个 sleep 都是取消点** |

**讲解话术**："真实模式和模拟模式实现同一个 async generator 接口，所以上层完全不用改。真实模式的关键是不等整段生成：SSE 每来一个 `delta.content` 就 `yield`，端到端延迟从整段生成时间降到首块时间。模拟模式是明确标注的占位流，只回显输入、轮次与打断位置并按 3 字符切块，所以它复现的是时序、取消点和增量广播，不是语义理解，界面上一直有醒目标识。"

**可能被问**：MOCK 算不算"伪造 AI 接口调用"？→ 不算，因为它**从不发起 HTTP 请求**，`hello` 帧、界面徽章、README、测试报告四处都明确标注是模拟；真实 API 路径单独实现，并已在智谱 `glm-4.7` 上完成 **8/8 真实验收**（`docs/TEST_REPORT.md` §7），演示环境当前即为真实模式。

---

### 2.4 `backend/websocket_handler.py` — 核心（花最多时间讲）

| 代码 | 作用 |
|------|------|
| `SessionRuntime` | 每会话独立状态：连接集合、当前生成任务、生成态、互斥锁、`last_activity`、`last_proactive`、`awaiting_user_reply` 闩锁 |
| `handle()` | `accept()` → 发 `hello` → 循环 `ws.receive()` 分派 text/bytes/disconnect → `finally` 解绑连接。**生成任务与连接解绑**，断线不影响任务跑完落库 |
| `_ensure_greeting()` | 空会话自动 `trigger=greeting` → **需求 1：AI 主动发起** |
| `_on_message_send()` | ① 校验空消息/超长 ② 用户消息落库并广播 ③ `_cancel_active_locked()` ④ 读历史 ⑤ 构造上下文 ⑥ 启动新任务 |
| `start_generation()` | `asyncio.Lock` + `task` 双重保证同会话只一个生成任务；插入 `streaming` 占位；`create_task(_generate)` + done_callback |
| `_generate()` | 广播 `thinking` → `async for delta` → 每块 `append_message_content` + `ai:chunk` → `ai:done` + `status done`；`except asyncio.CancelledError: raise`（收尾交给取消方） |
| `_cancel_active_locked()` | **本项目最关键函数**（调用方持有 `rt.lock`）：先捕获 `state` 并把 `rt.task` / `rt.state` 置 `None` → 置 `state.cancelled` → `task.cancel()` → 锁内 `await task` → 定稿 `interrupted` → 广播 `ai:interrupted` → 返回已生成文本 |
| `_on_task_done()` | 清理注册表并检索异常，避免 "Task exception was never retrieved" |
| `idle_watcher()` | 每秒扫描：有连接 + 无活跃任务 + 超时 + 本轮未问过 + 会话非空 → `trigger=idle` 启动主动询问并置位 `awaiting_user_reply` 闩锁 |
| `broadcast()` | 同会话所有连接广播，单连接失败只移除它自己 |

**讲解话术（建议按这个顺序讲 3 分钟）**：
1. "一次 AI 回复 = 一个 `asyncio.Task`，`SessionRuntime.task` 持有它，配合会话命令锁 `rt.lock` 保证同会话互斥。全项目只有两把锁，顺序固定为 `rt.lock → _registry_lock`。"
2. "`task.cancel()` 不会强杀协程，它只在下一个 `await` 注入 `CancelledError`。我们的取消点就在 SSE 读取 / `asyncio.sleep`。"
3. "任务内捕获到取消只做 `raise`，**真正的收尾由取消发起方做**：在同一个 `rt.lock` 临界区里等旧任务彻底结束，把 `chunks` 拼起来落库为 `interrupted` 并广播，再启动新任务。用户消息落库、取消、启动三步是**一条原子命令**，并发插话不会出现消息落库却没回复。"
4. "返回的这段文本就是『被打断的位置』，连同历史和新的用户消息一起交给 `build_messages()`，新任务自然接续。"

**必讲的踩坑（很能体现工程能力）**：
> 首轮测试 C05 失败。根因是 `asyncio.Task` 的 done_callback **先于** `await task` 的唤醒被调度，
> 回调把 `rt.state` 置空，取消方再读就丢了 `chunks`。修复是取消前先捕获局部引用；
> v2.7 进一步改为先在锁内把 `rt.task` / `rt.state` 置 `None` 再 `cancel()`，
> 使回调的 identity CAS 落空，既不丢片段也不会误清新任务。
>
> 答辩反馈又指出「并发控制不合理、有的用一把锁有的用两把锁、前端会画一个会话却显示另一个会话内容」。
> 核查属实：原先只有 `start_generation()` 取锁，取消 / done-callback / idle / 删除都裸写同一份状态；
> 「取消 → 启动」还跨多个 `await`；前端除 `history` 外不校验 `session_id`。
> v2.7 统一为两层锁 + 固定锁序 + 帧归属双端校验，并用 `scripts/concurrency_test.py`
> 6 项真实压力测试（多连接并发插话 / 帧隔离 / 快速切换 / 删除竞态 / 多连接广播 / 浏览器串台）验证，
> 详见 `docs/CONCURRENCY.md` 与 `docs/CHANGELOG.md` v2.7.0。
>
> 还有一题很值得主动讲：演示时「同一段话出现两个气泡」，看起来像前端重复渲染。
> 我先查 DB 确认是两条独立消息（`trigger=user` 与 `trigger=idle`、`chunks=87` 完全相同），
> 排除前端与闩锁，定位到 `build_messages()` 只在历史无 user 消息时才补协议级触发消息 ——
> idle 时请求以「上一条 assistant 完整回复」结尾，模型把它续写复述了。
> 修法是 `greeting`/`idle` 无条件在末尾追加明确禁止复述的协议级 user 消息，
> 并用 `scripts/idle_dedup_test.py --live` 真实测相似度从 ≈1.0 降到 0.014。
> **讲这个能体现「先定位数据再改代码」，而不是猜着打补丁。**

---

### 2.5 `frontend/app.js` — 只渲染，不做业务判断

| 代码 | 作用 |
|------|------|
| `connect()` / `scheduleReconnect()` | WS 建立、指数退避重连、重连后重新拉列表与当前会话历史 |
| `handle(frame, ws)` | 按 `type` 分派 12 类服务端帧；开头统一校验连接实例与 `session_id` 归属，丢弃旧连接 / 别的会话帧；`hello` 显示模式徽章与空闲阈值 |
| `resetViewState()` | 切换会话时清空气泡、生成中 / 失败 / 主动询问状态，避免 A 的状态栏显示在 B 上 |
| `createBubble()` / `appendDelta()` / `finalizeBubble()` | 按 `message_id` 找到气泡，`textContent` 追加增量；`caret` 光标 + 三点思考动画 |
| `updateSendButton()` | AI 生成中把按钮变成「插话发送」，**输入框永不禁用** |
| `ai:interrupted` 分支 | 气泡定格 + 加「已中断 · 已保留」标签 |
| `ai:done` 分支 | 加「流式 N 块 · X.Xs」标签（服务端下发 `chunks`/`elapsed_ms`） |
| `scroll` 监听 | 用户上翻时暂停自动滚动并显示「回到最新」 |
| `initTheme()` | `data-theme` + `localStorage` 持久化 |

**讲解话术**："前端连用户消息都不自己上屏，而是等服务端 `message:user` 回显，所以顺序、id、时间戳全以服务端为准，刷新和重连都不会错位。所有用户内容用 `textContent` 写入，从根上避免 XSS。每帧还会校验 `session_id` 是否属于当前会话，因此生成中切会话不会把 A 的内容画到 B 的界面上（P06 用真实浏览器验证过）。"

---

## 3. 六个必考原理

### 3.1 为什么用 WebSocket 而不是 HTTP 轮询 / SSE？
- 轮询有延迟和无效请求；SSE 是**单向**（服务端→浏览器），用户插话还得另开 HTTP 请求。
- 本项目需要「服务端持续推 chunk」+「客户端任意时刻推新消息」+「服务端据新消息立刻取消任务」，
  是典型全双工场景，WebSocket 一帧即可同时承载插话信号。
- 补充：OpenAI 官方文档也把 SSE 流式与 WebSocket 模式并列，后者用于持续连接 + 增量输入。

### 3.2 `asyncio.cancel()` 到底取消了什么？
- `task.cancel()` 只做标记，在协程下一次 `await` 处抛 `CancelledError`（Python 3.8+ 继承 `BaseException`，不会被 `except Exception` 吞掉）。
- 本项目取消点：`httpx` 读 SSE 行 / `asyncio.sleep(MOCK_CHUNK_DELAY)`。
- 所以"立即取消"是**下一个取消点立即**，在演示中约几十毫秒。

### 3.3 为什么中断收尾放在取消方？
- 被取消任务内继续 `await` 可能遭遇二次取消或不可预期调度；
- 由 `_cancel_active_locked()` 在 `await task` 之后统一做 DB 定稿 + 广播，既安全又保证顺序（先收尾、后起新任务）。

### 3.4 已生成部分为什么不丢？
- 每个 chunk 都执行 `UPDATE content = content || ?`，不是只在结束时写一次；
- 取消只改 `status`，不改 `content`；`meta.interrupted_at` 记录被打断的字符位置；
- 前端 `ai:interrupted` 用服务端返回的 `content` 覆盖气泡并加标签，前后端一致。

### 3.5 流式输出为什么低延迟？
- 服务端不等模型整段生成，SSE 每读到一个 `delta.content` 就 `yield` → WS 推 `ai:chunk` → 前端追加 DOM；
- 首块延迟（TTFB）决定用户感知，而不是整段耗时；
- `ai:done` 只做定稿，不重新发送整段（前端用 `content` 覆盖保证与 DB 一致）。

### 3.6 断线、空消息、异常怎么兜住？
- `handle()` 的 `finally` 解绑连接；生成任务不绑连接，继续跑完落库；
- 前端指数退避重连，重连后用 `history` 重建；
- 空消息/超长/畸形 JSON/未知类型/会话不存在统一走 `error` 帧，且不写入历史；
- 上游 API 失败 → `AIServiceError` → 保留已生成部分 + 明确报错，**不静默降级、不伪造成功**；
- 启动自检修复残留 `streaming` 行。

---

## 4. 常见追问 Q&A

| 追问 | 回答要点 |
|------|----------|
| 插话时旧任务真的停了吗？怎么证明？ | C05 测试：等第 4 个 chunk 后插话，旧气泡不再增长，DB 行 `status=interrupted` 且 `meta.reason=user_interrupt`，新回复 `message_id` 更大 |
| 取消会不会丢掉已经生成的字？ | 不会。每块都原子追加落库；`finalize_message` 只改状态 |
| 新回复怎么知道前面说到哪？ | `_cancel_active_locked()` 返回片段 → `ReplyContext.interrupted_content` → `build_messages()` 在系统提示里写入片段，并在被打断的 assistant 消息后加标记 |
| 两个标签页同时操作同一会话会怎样？ | 连接按 `session_id` 分组广播；`SessionRuntime.task` + `rt.lock` 按会话互斥，不会起两个生成任务；P05 实测两连接收到完全相同的增量块序列 |
| 并发控制会不会「有的地方一把锁、有的两把锁」？ | v2.7 已统一：只有 L1 会话命令锁与 L2 注册表锁，锁序固定 `L1 → L2`，L2 内绝不取 L1；`_generate` 不取锁，唯一免锁写是同步 done-callback 的 identity CAS（无 await）。各路径锁使用对照见 `docs/CONCURRENCY.md` §4 |
| 切换会话时会不会画出别的会话的内容？ | 不会：服务端 `broadcast()` 按 `_bindings` 逐连接二次校验并给会话帧补 `session_id`，前端 `handle()` 统一校验帧归属与连接实例，`switchSession()` 重置生成中/失败/闩锁状态。P03、P06 用 WS 帧与真实浏览器 DOM 双重验证 |
| 用户断网时 AI 还在生成吗？ | 在。生成任务与连接解绑，继续跑完并落库；重连后 `history` 能看到完整回复 |
| 为什么每块都写数据库？ | 保证被打断 / 进程强杀时已生成文本不丢；WAL 让高频写不阻塞读 |
| 真实 API 怎么接？ | OpenAI 兼容 `/chat/completions` + `stream:true`；改 `.env` 的 Key / `AI_PROVIDER` / `*_MODEL` 即可，SSE 解析已实现并经真实智谱 8/8 验收 |
| 没有密钥时是不是在"假装调 API"？ | 不是。`AIService.mock` 分支不发任何 HTTP 请求，`hello` 帧、界面徽章、README、测试报告四处标注；有密钥时走真实 API，已在智谱 `glm-4.7` 上 8/8 实测（报告 §7） |
| 密钥会不会泄露？ | `.env` 在 `.gitignore`；代码无默认值；`describe()` 下发的信息不含 key；SQL 全参数绑定；前端全 `textContent` |
| 为什么用 SQLite 不用 Redis/Postgres？ | 单机演示、零运维、文件即数据库；`doc` 里也说明了多机部署需外部任务协调 |
| 空闲询问会不会刷屏？ | 不会：`awaiting_user_reply` 闩锁保证一轮沉默只问一次，用户再次发言才复位；另要求有连接、无活跃任务、会话非空。C11 会再静默 15s 断言 AI 消息数不变 |
| 深色模式怎么做到一键换肤？ | 所有颜色走 CSS 变量，只切换 `<html data-theme>`，`localStorage` 记住偏好 |
| 这个系统能上生产吗？ | 不能直接用：单进程任务表、无认证、无 token 预算、MOCK 无语义。定位是教学/考核演示，局限在 README §10 明示 |

---

## 5. 现场演示脚本（约 3 分钟）

1. **开场**：`python run.py` → 打开 `http://127.0.0.1:8000` → 指认「本地模拟流式」徽章与三栏布局。
2. **AI 主动发起**：什么都不做，等 AI 主动流式问候 → 指状态栏「思考中 → 正在回复」。
3. **流式 + 插话（重点）**：发「讲讲 WebSocket」→ 等两秒 → 在它没说完时发「等一下，换话题」→
   指按钮变「插话发送」、旧气泡「已中断 · 已保留」、新气泡接续 → 指「流式 N 块 · X.Xs」。
4. **持久化**：新建会话再切回 → 刷新页面 → 历史与中断标记都还在。
5. **空闲询问**：看顶部倒计时归零 → AI 主动发问。
6. **深色模式 + 重连**：切主题并刷新；Ctrl+C 停服务，界面显示「Ns 后重连」，重启后自动恢复。
7. **收尾证据**：跑 `python scripts/smoke_test.py`，展示 13/13 与 `docs/test_results.json`。

更细的 GIF 分镜见 `docs/GIF_GUIDE.md`。

---

## 6. 竞品基准对标（交付前必做）

**基准来源（2026-12-13 检索）**
- OpenAI 官方《Streaming API responses》：`stream=true` 走 SSE，边生成边处理；另有 WebSocket 模式支持持续连接与增量输入。
- OpenAI 官方《Streaming events》：`chat.completion.chunk` 的 `choices[0].delta.content`、`finish_reason`、`[DONE]`。
- OpenAI 帮助中心《ChatGPT 语音》：**"ChatGPT 说话时，我可以说话吗？可以……你可以在 ChatGPT 回复时打断它或继续说话"** —— 全双工打断是行业已验证的体验方向。
- 流式服务端实践文档：取消用 `AbortController` / 关闭连接；并明确警告 **EventSource 自动重连会重新发起一次全新的 LLM 调用**，可恢复流式需要把 partial output 按 traceId 落库回放。
- 主流产品界面观察（ChatGPT / Claude / Gemini 桌面端对比）：左侧约 23~27% 宽的会话列表、居中/底部输入区、深浅主题；生成中 ChatGPT 用脉冲点 + 停止按钮，Claude 用状态句 + 计时器。

### 结论一 · 借鉴什么
1. **布局范式**：左侧会话列表 + 中间消息区 + 底部输入框 + 深浅主题切换，降低使用者的学习成本。
2. **协议范式**：沿用 OpenAI 兼容 `delta` 增量 + `[DONE]` 的流式语义，服务端逐块解析、逐块下发。
3. **协作式取消**：用"中断信号 + 停止读取流"而不是强杀线程；对应本项目 `task.cancel()` + `CancelledError`。
4. **生成态可视化**：脉冲点、状态文字、计时信息 —— 本项目状态栏 + 三点动画 + 「流式 N 块 · X.Xs」。
5. **全双工打断的体验目标**：把语音实时模式里的 barge-in，用文字电话的方式复现。

### 结论二 · 差异化什么
| 维度 | 主流产品常见做法 | 本项目 |
|------|------------------|--------|
| 打断 | 「停止生成」按钮，主要目的是终止 | **插话即取消**，无需额外按钮；`message:send` 复用为插话信号 |
| 已生成内容 | 通常整段保留或丢弃，不参与后续推理 | **逐块落库** + `status=interrupted` + `meta.interrupted_at`，并作为下一轮上下文输入 |
| 续答 | 用户重新提问，从零开始 | 系统显式注入「被打断的位置 + 新输入」，要求模型自然接续且不重复 |
| AI 主动性 | 一般由用户先开口 | 空会话 **greeting** + 沉默 **idle** 主动询问，闩锁保证一轮只问一次、不刷屏 |
| 可讲解性 | 机制黑盒 | 气泡显示块数与耗时、顶部空闲倒计时、13 项自动化验收、架构图/时序图齐全 |
| 可运行性 | 需要账号 / 密钥 / 联网 | **无密钥 MOCK 模式**完整跑通全部交互；密钥只走环境变量 |

### 结论三 · 规避什么
1. **不用 EventSource 自动重连**：它会重连并触发一次全新的生成，与"保留已生成部分并续答"冲突 → 用 WS + 服务端任务表 + 重连后 `history` 回放。
2. **不把 partial output 只放内存**：进程一挂就丢 → 每块原子 `UPDATE`，并加启动自检修复僵尸状态。
3. **不在被取消任务内部 `await` 收尾**：有二次取消与调度顺序陷阱（本项目首轮真实踩坑）→ 收尾交给取消发起方。
4. **不硬编码密钥、不在无密钥时伪造 API 调用**：MOCK 全程显式标注，真实 API 失败明确报错而非静默降级。
5. **不用同步 sqlite3 阻塞事件循环**，也不用 `innerHTML` 渲染用户内容。
6. **不引入超出演示范围的复杂度**（前端框架、微服务、多租户、token 压缩），确保每个模块都能在 3 分钟内讲清楚。

---

## 7. 验收标准逐条验证（需求 → 证据）

| 需求 | 自动化用例 | 手工界面证据 |
|------|------------|--------------|
| 1 AI 主动发起 | C03（44 块 / 130 字） | 新建会话自动问候，标「AI 主动发起」 |
| 2 流式回复 | C03 / C04（52 块，拼接一致） | 逐字出现 + 「流式 N 块」 |
| 3 随时插话 | C05（第 4 块时插话） | 输入框不禁用、按钮「插话发送」 |
| 4 立即取消 | C05 | 旧气泡停止增长 |
| 5 保留已生成部分 | C05（保留 12 字 + DB 校验） | 「已中断 · 已保留」 |
| 6 上下文续答 | C06（`build_messages` 直接验证）+ C05 | 新回复引用打断片段与新话题 |
| 7 空闲主动询问 | C11（静默 6s，用户消息数为 0） | 倒计时归零后 AI 发问 |
| 8 多会话 | C07（会话数 2、历史隔离） | 左侧新建/切换/删除 |
| 9 完整持久化 | C08（重连恢复 7 条） | 刷新页面历史仍在 |
| 10 历史滚动 | C12（滚动逻辑源码检查） | 上翻暂停自动滚动 + 「回到最新」 |
| 11 时间戳 | C04 / C09 | 气泡下方本地时间 |
| 12 状态显示 | C04（thinking→streaming→done） | 顶栏状态栏 + 三点动画 |
| 13 深色模式 | C12（CSS 变量 + localStorage） | 右上角切换并记住偏好 |

附加验收：`C01` 静态资源/健康检查、`C10` 异常输入、`C13` 表结构与 WAL。

---

## 8. 假设与局限（主动说明，别等老师问）

- **假设**：单机单进程、无用户体系、同一会话可被多个标签页同时观看；本机已配置智谱 Key 并运行真实模式，无密钥时自动降级为 MOCK。
- **局限 1**：`SessionRuntime` 任务状态与两层锁是进程内内存对象，多 worker / 多机部署需 Redis 等外部协调（锁序与边界见 `docs/CONCURRENCY.md` §6）。
- **局限 2**：上下文取最近 20 条，无 token 预算与长对话摘要。
- **局限 3**：空闲判定基于"最后一条用户/AI 消息时间"，不感知打字状态。
- **局限 4**：MOCK 是明确标注的占位流，只回显输入/轮次/打断位置，无语义理解；真实 API 已在**智谱 glm-4.7** 上 8/8 实测，但 DeepSeek 预设与其他模型未逐一真实调用，见 `docs/TEST_REPORT.md` §5/§7。
- **局限 5**：C12 深色模式是静态源码检查，浏览器视觉效果需手工确认（README §7 清单）。
- **可演进方向**：把进程内任务注册表与锁换成 Redis Pub/Sub / 分布式锁、加 token 预算与摘要、加用户认证、接入真实全双工语音模型。
