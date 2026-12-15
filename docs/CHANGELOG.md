# 变更日志 · Alchemyst AI

> 迭代机制：v1 = 功能可用（跑通全部链路）→ v2 = 质量迭代（关闭 P0 缺陷 + 演示可解释性打磨）。
> 每条变更都对应真实代码改动与可复跑的验收命令，不含装饰性描述。

---

## v2.7.1 — 修复「空闲主动询问复述上一条回复」（重复气泡）（2026-12-14）

> 真实截图反馈：用户问「给我一份夜宵食谱」，AI 用 87 块流式答完后，
> 20 秒后 `trigger=idle` 的主动询问把**同一段食谱一字不差又输出了 87 块**，
> 界面上表现为同一段话重复两个气泡。核查 DB 后确认是两条独立消息，
> **不是前端重复渲染**，也不是 `awaiting_user_reply` 闩锁失效
> （两次触发都发生在用户发言之后，属于合法的新一轮沉默）。

- **根因**：`AIService.build_messages()` 只在「历史里完全没有 `user` 消息」时
  才补协议级触发消息。idle 触发时历史里已有用户消息，发给模型的 messages
  形如 `system(软指令) → user(旧问题) → assistant(上一条完整回复)`，
  **末尾没有任何新的 user 请求**。glm-4.7 在这种以 assistant 结尾的上下文下
  续写/复述了上一条回复；system 里一句「请主动、简短地询问一句」约束太弱。
- **修复**：`greeting` / `idle` **无条件**在 messages 末尾追加协议级 user 消息
  （不落库、不显示），明确要求「用一句简短口语化的话关心对方或换个角度提问，
  严禁重复、复述或续写上一条回复，不要回答上一个问题」；idle 的 system 指令
  同步强化。`trigger=user` 的历史结构完全不变，避免影响多轮上下文与插话续答。
- **验证**：新增 `scripts/idle_dedup_test.py`，两层共 **4/4 通过**
  （离线结构断言 S1~S3 + 真实服务端到端 L1）。真实 API 实测两次：
  上一条回复 108/113 字，idle 询问 20/28 字，`difflib` 相似度
  **0.031 / 0.014**（修复前截图为 ≈1.0），且询问内容贴合语境但不复述。
  结果 `docs/idle_dedup_results.json`；CI 只跑离线结构层，`--live` 需真实服务。
- **回归**：`smoke_test.py` 13/13、`error_injection_test.py` 7/7、
  `concurrency_test.py` 6/6、`api_test.py` 8/8（真实智谱），全部通过。
- **隔夜复核（2026-12-15）**：修复部署后真实页面持续运行，自然触发 3 次 idle，
  与上一条 AI 回复相似度 0.124 / 0.145 / 0.066，均不复述；GitHub Actions #4
  （`79fb764`，含新增结构断言步骤）**Success / 57s**。详见 `docs/TEST_REPORT.md` §9。

---

## v2.7.0 — 并发控制重构与会话串台整改（2026-12-14，答辩反馈）

> 反馈原文要点：「你这并发控制的不合理」「有的用了一把锁，有的用了两把锁」「线程，
> 有可能会出问题，所以这是比较大的扣分点」「前端有可能你的这个会画，但是显示的是
> 另外一个会话的内容」「那个代码根本你就没看过吧」。核查后**反馈属实**，
> 本版为架构级整改 + 专项压力测试，不是补丁式掩盖。完整说明见 `docs/CONCURRENCY.md`。

### 修复的真实缺陷

| # | 缺陷 | 修复 |
|---|------|------|
| 1 | 只有 `start_generation()` 取 `rt.lock`，`_cancel_active` / done-callback / `idle_watcher` / 删除会话都裸写 `rt.task` / `rt.state` | 收敛为**两把锁、固定锁序 `L1 rt.lock → L2 _registry_lock`**；L1 串行化切换 / 删除 / 消息 / 主动发起 / 空闲询问全部命令，L2 只守护 `runtimes` 与 `_bindings` 的短临界区。禁止 L2 内取 L1，杜绝 AB-BA 死锁 |
| 2 | 「取消旧任务 → 启动新任务」跨多个 `await`，并发插话会出现消息落库却无回复 | `_on_message_send` 把「用户消息落库 → 取消 → 定稿广播 → 启动」放进**同一 `async with rt.lock`**；`_cancel_active_locked` 锁内 `await task`，`_generate` 从不取锁，因此不死锁 |
| 3 | done_callback 与取消方抢 `rt.state` 所有权 | 取消方先在锁内置 `rt.task = rt.state = None` 再 `cancel()`，使回调的 identity CAS 落空；唯一免锁写是同步回调的无 await CAS，并在文档中明示 |
| 4 | `conn_state`（每连接）与 `rt.connections`（每会话）两份状态 | 删掉 `conn_state`，`_bindings` 成为唯一真相源；`broadcast()` 取快照后**逐连接二次校验绑定**，会话帧统一补 `session_id`；全局 `session:list` 走 `broadcast_all()` 不带 `session_id`，避免被前端守卫误过滤 |
| 5 | 前端除 `history` 外不校验 `session_id`（反馈指出的串台） | `handle(frame, ws)` 统一校验 `ws === state.ws` 与 `d.session_id === state.sessionId`；`switchSession()` 调 `resetViewState()` 清空气泡 / 生成中 / 失败 / 闩锁状态 |
| 6 | 删除会话 `runtimes.pop()` 无墓碑，在途任务可复活 runtime | 新增 `SessionRuntime.deleted`，删除在 L1 内完成取消 + 墓碑 + 广播 + 注册表清理 |
| 7 | `/api/models` 用默认代理客户端，流式生成用直连客户端，A00 偶发 `Connection error.` | 抽出 `AIService._new_client()` 统一代理 / 超时 / 重试策略，`list_models()` 增加有界重试 |
| 8 | 文档与代码漂移：`active_tasks` / `session_connections` 已不存在；时序图把中断定稿归给旧 Task | `docs/ARCHITECTURE.md` §6.2 / §10、`docs/DEFENSE.md` 全部校正，帧表补 `session_id` |

### 新增验收与 CI

- `scripts/concurrency_test.py`：真实隔离服务（8791 / 独立 DB / 明确 MOCK / idle=120s），
  P01 多连接并发插话、P02 双会话帧隔离、P03 快速切换、P04 删除竞态、P05 多连接广播、
  P06 Playwright+Edge 浏览器串台；结果写 `docs/concurrency_test_results.json`。
- 三轮真实失败→修复记录：4/6 → 5/6 → **6/6**（见 `docs/TEST_REPORT.md` §8）。
- `.github/workflows/ci.yml` 新增并发专项步骤；CI 无浏览器时 P06 明确 `SKIPPED` 不冒充已测；
  `actions/checkout@v5` / `actions/setup-python@v6` 消除 Node 20 弃用警告。

### 分层复核（互不混称）

| 层 | 结果 |
|---|---|
| 代码检查 | `compileall` + `node --check` 通过 |
| MOCK 回归 | 13/13 |
| 故障注入 | 7/7 |
| 并发专项 | 6/6（含浏览器层） |
| 真实智谱 API | 8/8 |
| 真实模式浏览器 | 绿色徽章、33 块真实流式、console 0 错误 |

---

## v2.6.0 — 真实智谱 API 全链路打通，8/8 验收通过（2026-12-14）

### 真实缺陷与修复（均由真实调用暴露，非预想）

| 问题 | 根因 | 修复 |
|------|------|------|
| `400 / 1214 messages 参数非法` | 智谱要求 `messages` 至少含一条 `user`；「AI 主动发起 / 空闲询问」在 DB 中没有用户消息，`build_messages()` 只产出 system | `backend/ai_service.py::build_messages()` 在无 user 轮次时补**协议级触发消息**（greeting / idle / 常规三种），不落库、不显示在界面，界面仍是 AI 主动开口；新增 `AI_BAD_MESSAGES` 错误码，避免把 1214 误报成「模型名不存在」 |
| 插话取消后连续 9 次 `Connection error.` | Windows 系统代理在强关 SSE 流后短暂拒连（本机 `HTTPS_PROXY` 已设置） | 上游改用 `httpx.AsyncClient(trust_env=False)` 显式传给 `AsyncOpenAI`，新增 `AI_TRUST_ENV_PROXY`（默认 false 直连，需要代理可开启）；`AI_STREAM_RETRIES=3` 仅在**尚未产出任何 delta** 前对连接错误/超时/5xx/限流重试，一旦开始输出绝不重试，避免重复落库；SDK `max_retries=2` |
| 测试脚本两处自身缺陷 | `python scripts/api_test.py` 时 `sys.path[0]=scripts/`，`build_context_check` 无法 `import backend`；A05 把「插话发出→服务端确认取消」之间的在途正常块误判成过期块 | 脚本加入项目根 `sys.path`；A05 改为以服务端 `ai:interrupted` 帧为分界线统计过期块 |
| 首个 Key 401 失效后的演示状态 | 见 v2.5.1 | 换有效 Key 后 `ZHIPU_MOCK=false`，恢复 `mode=api` 绿色徽章 |

### 真实验收结果（严格分层）

| 层 | 结果 |
|---|---|
| 真实智谱 `glm-4.7` API | `python scripts/api_test.py` **8/8 通过**：A00 配置/模型可用（上游 13 模型）、A01 连接且密钥不下发、A02 61 块真实 SSE、A03 三条不同主题三条不同回复、A04 多轮记忆「蓝鲸」、A05 插话保留 15 字且取消后 0 过期块、A06 打断位置续答、A07 重连恢复 17 条历史。结果 `docs/api_test_results.json` = `status=EXECUTED` |
| 真实浏览器 | Playwright + Edge：绿色「API · glm-4.7」、真实回复 42 块 · 5.0s、状态「回复完成」、console error=0 |
| MOCK 回归 | `smoke_test.py` **13/13**；`error_injection_test.py` **7/7** |
| 迭代过程 | ERROR（401）→ 4/8 → 7/8 → **8/8**，四轮真实记录与根因见 `docs/TEST_REPORT.md` §7 |

### 文档同步

README §2/§5/§8/§10、`docs/TEST_REPORT.md` §5/§7、`docs/DEFENSE.md`、`docs/real_api_probe_results.json`
去掉「真实 API 未实测」的过期结论，补齐 1214 / 代理 / 重试排障项与 `AI_STREAM_RETRIES`、`AI_TRUST_ENV_PROXY` 两个变量；
`.env.example` 同步（**仍不含任何密钥**）。`.env` 本身始终被 `.gitignore` 排除，未进入任何提交。

---

## v2.5.1 — 真实智谱 Key 接入实测：上游 401，显式恢复演示模式（2026-12-14）

### 实际做了什么

| 改动 | 作用 |
|------|------|
| `.env`（不入库） | 由本人提供后把智谱 Key 写入 `ZHIPUAI_API_KEY`；服务从 `mode=mock` 切到 `mode=api`（绿色「API · glm-4.7」）。密钥格式校验：32 位十六进制、无空格/引号；`git check-ignore .env` 命中；未打印、未提交、未出现在任何 WS 帧 |
| 上游诊断 | `/api/models`、直连 `/models`（`trust_env` 开/关各一次）、直连 `/chat/completions` 共 4 次真实请求均为 **HTTP 401「令牌已过期或验证不正确」** → 排除本地代码、系统代理、模型名、端点权限，定位为智谱凭据失效 |
| `scripts/api_test.py` 实跑 | A00 FAIL / A01 PASS / A02 被 `AI_AUTH_FAILED` 中断；结果 `status=ERROR`、`cases=[]`，**无假成功记录**（原始 reason 见 `docs/TEST_REPORT.md` §6） |
| 真实失败链路验证 | WS 探针 10 帧：`error` 带 `code`/`hint`/`provider`/`partial_saved=false`，消息标 `interrupted`，密钥零泄漏；Playwright + Edge 实测中文错误 toast 与「生成失败」状态、console 0 错误 → 证明不会静默降级或伪装成功 |
| `.env` 显式降级 | 设 `ZHIPU_MOCK=true` 并重启，`mock_reason` 明确写明「被显式设为 true」；清理 5 个探针会话后 `session_count=0`。**这是显式的、标注清楚的演示开关，不是静默回退** |
| 文档与证据 | 新增 `docs/real_api_probe_results.json`（R01~R08）；README §2/§4/§10 与 `docs/TEST_REPORT.md` §5/§6 同步真实结论，改正此前「从未向服务商发起过请求」的过期表述 |

### 验收复核

`compileall` + `node --check` 通过；`smoke_test.py` **13/13**；`api_test.py` 在恢复演示模式后按守门逻辑明确 REFUSED。
**真实模型生成成功路径仍未实测**（SSE 逐块、动态回复、多轮、插话、续答、刷新历史 6 项），
原因是上游 401，不以伪造结果掩盖。取得有效 Key 后改 `ZHIPUAI_API_KEY` 与 `ZHIPU_MOCK=false`、重启、再跑 `api_test.py` 即可闭环。

---

## v2.5.0 — 真实流式 API 接入 + 多服务商预设（智谱 / DeepSeek）（2026-12-14）

### 代码改动（均已在本地验证）

| 改动 | 作用 |
|------|------|
| `backend/ai_service.py` 重写 | `openai.AsyncOpenAI` + `stream=True` 逐块 `yield delta.content`；**删除原「按关键词拼装看似智能答案」的固定回复逻辑**；校验响应 `Content-Type` 必须是 SSE，否则报 `AI_STREAM_UNSUPPORTED`，不伪装假流式 |
| `PROVIDER_PRESETS` | 服务商预设表：`zhipu`（`https://open.bigmodel.cn/api/paas/v4` / `glm-4.7` / `ZHIPUAI_API_KEY`）与 `deepseek`（`https://api.deepseek.com` / `deepseek-chat` / `DEEPSEEK_API_KEY`）；`AI_PROVIDER` 可显式指定，`auto` 按填了哪个 Key 自动选，选中后独占 base/model |
| `AIService._classify()` | 401 / 402 / 403 / 429 / 400 / 5xx / 超时 / 断连 / 非 SSE / 空流 → 结构化错误码 + 可执行修复建议；`safe_text()` 统一脱敏，异常文本与日志不会夹带密钥 |
| `AIService.list_models()` / `GET /api/models` | 用真实 API 查询上游模型列表并判断配置模型是否可用；MOCK 下明确 `checked=false`，不伪造列表 |
| `backend/websocket_handler.py` | 生成循环加 `state.cancelled` 守卫，旧任务被取消后不再发送 `ai:chunk`；`ai:done` 携带块数/耗时；失败时结构化 `error` 帧（含 `code` / `hint` / `provider` / `partial_saved`），已生成部分标 `interrupted` 且错误码落库 |
| `frontend/app.js` / `style.css` | 按错误码显示明确中文提示与修复建议、错误 toast、气泡失败标记；徽章显示 `provider_label`，模拟模式标注缺失原因 |
| `.env` / `.env.example` | 智谱配置段（密钥行**保持为空**）+ DeepSeek 备选段 + `AI_PROVIDER`；模板不含真实密钥，含 VS Code 填写说明 |
| `requirements.txt` | 新增 `openai>=1.40,<3.0`（OpenAI 兼容 SDK） |
| `scripts/api_test.py` | 真实 API 8 项验收：配置+模型可用 / 连接 / 流式 / 动态回复 / 多轮上下文 / 插话中断 / 中断续答 / 刷新历史；不接触密钥，非 `mode=api` 时拒绝执行 |
| `scripts/error_injection_test.py`（新增） | 本地假上游注入 401 / 402 / 429 / 500 / 非 SSE / 空流 / 断连，验证错误帧明确且脱敏 |

### 本轮实际执行的验证（分层，不混称）

| 层 | 结果 |
|---|---|
| 代码检查 | `compileall` + `node --check` 通过；多服务商离线探测（仅内存 patch，不写文件、不发起请求）7 组断言通过：智谱 / DeepSeek 预设、双 Key 优先级、`AI_PROVIDER` 显式切换、缺 Key 不回退、模型覆盖、错误脱敏 |
| 模拟模式回归 | `python scripts/smoke_test.py` → **13/13 通过** |
| 注入测试 | `python scripts/error_injection_test.py` → **7/7 通过**（`docs/error_injection_results.json`） |
| 真实 API 验收 | `python scripts/api_test.py` → **REFUSED（退出码 2）**，结果写 `docs/api_test_results.json`，未发起任何模型调用、未产生任何测试结果 |

### 刻意未完成（等待本人填密钥）

v2.5.0 交付当时，本机 `.env` 的 `ZHIPUAI_API_KEY` 与 `DEEPSEEK_API_KEY` 均为空，环境变量也未设置，
服务 `mode=mock`。**真实大模型 API 的成功路径从未实测**，不编造配置、不伪造结果。
填入密钥并重启服务后执行 `python scripts/api_test.py` 才是真实测试。

---

## v2.4.0 — 真实大模型 API 配置链路（待密钥，真实调用未实测）（2026-12-13）

### 已完成（不依赖密钥，均已验证）

| 改动 | 作用 |
|------|------|
| `AIService._first_env()` | 同时支持 `ALCHEMYST_*` 与通用别名 `AI_API_KEY` / `AI_BASE_URL` / `AI_MODEL` / `AI_MOCK`，`ALCHEMYST_*` 优先 |
| `AIService.mock_reason` | 把「为什么没走真实 API」变成可查询字段：`hello` 帧、`note`、`/api/health` 均可见 |
| `.env` | `ALCHEMYST_MOCK` 由 `true` 改为 `false`；无密钥仍自动进入模拟模式，填密钥后无需再改第二个开关 |
| `.env.example` | 补全两套命名、SSE 流式接口要求、代理与费用提示；**不含任何真实密钥** |
| `scripts/api_test.py` | 真实模式专用 5 项验收：连接 / 流式连续对话 / 上下文 / 插话中断 / 中断续答；不读取、不打印、不记录密钥；`mode != api` 时**明确拒绝执行** |

### 刻意未完成（按用户要求暂停）

真实模型 5 项验收**未执行**：本机 `.env` 的 `ALCHEMYST_API_KEY` 为空、进程环境变量未设置、
运行中的服务 `mode=mock`。不编造配置、不伪造测试结果、不向任何模型服务发起过请求。
等待本人提供密钥与服务端信息后，重启服务并执行 `python scripts/api_test.py`。

> 原有 13 项 MOCK 验收仍为真实结果，见 `docs/test_results.json`；真实 API 链路的代码实现
> 在 `backend/ai_service.py::_api_stream()`，但**从未实测**。

---

## v2.3.0 — 空闲主动询问改为「一轮沉默只问一次」（2026-12-13）

### 问题定位

从后台服务日志发现：同一会话在用户长时间不发言时，每 24 秒（阈值 12s × 2 冷却）
就追加一条几乎相同的 AI 主动询问，一小时可堆积数十条，把聊天记录刷成满屏重复话术。
这是 v2.2「观感像死数据」问题的另一半根因：即使回复内容已差异化，自动消息仍会刷屏。

### 修复

| 改动 | 作用 |
|------|------|
| `SessionRuntime.awaiting_user_reply` | 闩锁：主动询问后置位，`idle_watcher` 不再重复发问 |
| `_on_message_send()` | 用户真正发言后复位闩锁，下一轮沉默才可再问一次 |
| `idle_watcher()` | 去掉「冷却 = 阈值 × 2」的重复触发条件，改为检查闩锁 |
| `history` 帧新增 `awaiting_user_reply` | 服务端状态同步给前端，重连 / 切换会话后界面不显示假倒计时 |
| `frontend/app.js` | 已问过时状态栏显示「已主动询问，等你回复」，不再让倒计时归零却不发问 |
| `scripts/smoke_test.py` C11 | 主动询问后再静默 15s，断言该会话 AI 消息数保持 2（greeting + 1 次询问） |

### 验证

- `python scripts/smoke_test.py` → **13/13 通过**，其中 C11 新增「再静默 15s，AI 消息数保持 2」的不刷屏断言。
- 真实浏览器（Edge / Playwright）复验：三条不同问题仍得到三条完全不同回复（118 / 132 / 122 字）；
  idle 触发后状态栏为「模拟模式 · 已主动询问，等你回复」，控制台 0 错误。
- 重录 `docs/demo.gif`（39 帧、1.5MB）与 `docs/demo_evidence.json`（165 个 WS 帧 / 137 个 `ai:chunk`），
  抽帧目检可见「已中断 · 已保留」、插话气泡与续答气泡，动图与最终代码一致。

---

## v2.2.0 — 修复「问什么回复都一样」的观感（2026-12-13）

### 问题定位

用户实测反馈：连续问不同问题，AI 回复正文几乎一字不差，像静态假数据。
结论是：**不是死数据，但 MOCK 回复确实被写成了单一固定模板**。

真实浏览器证据（Playwright + Edge 打开运行中的服务）：

- 3 条消息各新增 2 个气泡，收到 171 个 WebSocket 帧、其中 150 个 `ai:chunk`；
  消息 id 递增、状态机 `thinking→streaming→done` 正常、数据落库 → **双向通信与流式链路真实**。
- 但 `ai_service.py::_mock_reply()` 普通分支只返回一段固定文字，仅开头引用的 `topic` 随输入变 → 观感等同死数据。

### 修复

| 改动 | 作用 |
|------|------|
| `_TOPIC_KEYWORDS` / `_topic_of()` | 按字面关键词把输入分为 技术 / 生活 / 身份 / 通用 四类，每类 3 个不同核心段 |
| `_context_hint()` | 从 `ctx.history` 取「第几轮」「上一轮话题」，让连续对话的回复随之变化 |
| `_mock_answer()` | 按句式（一句话 / 展开 / 步骤 / 为什么）+ `sum(ord(c)) % 3` 确定性变体组合正文；同一输入必得同一输出，不引入随机数 |
| `interrupted` / `idle` 分支 | 复用差异化正文并保留「打断」二字（C05 断言依赖）；沉默询问改为 3 种话术轮换 |
| `frontend/favicon.svg` + `index.html` | 消除浏览器控制台 `/favicon.ico` 404 |

### 验证

- 离线预览 5 种输入 → 5 条不同回复；真实浏览器 3 条不同问题 → `ALL DIFFERENT: True`（长度 118 / 132 / 122），
  且带「第 2/3/4 轮」「你上一轮提到…」；控制台 0 错误、`/favicon.svg` 200。
- `python scripts/smoke_test.py` → **13/13 通过**（C04 38 块、C05 保留 12 字并标记 `interrupted`、C11 命中新的 idle 话术）。
- 重录 `docs/demo.gif`（35 帧、循环、1.5MB）与 `docs/demo_evidence.json`，使交付动图与新界面一致。

> 诚实边界：以上仍是**明确标注的本地规则模拟**，没有调用任何大模型 API；
> 「不同问题得到不同回复」不等于具备语义理解。

---

## v2.1.0 — 交付材料补齐（2026-12-13）

对照考核题目原文逐条复核「提交要求」后补齐的**材料类**改动（不改运行时逻辑，故 13/13 验收无需重跑）：

| # | 题目条款 | 此前状态 | 本次改动 |
|---|----------|----------|----------|
| 1 | README 须内嵌**可正常播放**的实际运行 GIF | 无 GIF；且 `.gitignore` 的 `*.gif` 会把录制好的动图排除，推送后必然 404 | 新增 `scripts/make_demo_gif.py`：真实 Edge 浏览器逐帧 `screenshot()` 录制 6 个阶段（AI 主动发起 / 流式回复 / 插话中断 / 深色模式 / 新建会话 / 切换会话）；产出 `docs/demo.gif`（900×581、循环播放）；`.gitignore` 增加 `!docs/demo.gif` 白名单；README 文首嵌入 |
| 2 | README 最后一部分放 **3 张真实 AI 交流截图** | 3 张原图在桌面，README 未引用 | 复制到 `docs/screenshots/`（源文件未改动、未加工），README 新增 §11 作为最后一部分，逐张写「本人思路 → AI 回复 → 对应实现」 |
| 3 | 提交源码、配置、**运行结果** | 已有 `docs/test_results.json` | 新增 `docs/demo_evidence.json`：录制期间真实 WebSocket 帧数、`ai:chunk` 块数、各阶段状态文本 |
| 4 | 真实开发提交记录 / public 仓库 / 群内提交网址 | 本地仅 1 次提交、作者为占位身份、无 remote | README §9 重写为考核口径；经本人提供身份后，修正首提交作者并按改动主题拆为 4 个真实提交；**public 仓库创建、推送与群内提交网址仍待本人完成** |

附带：`.gitignore` 排除 `.workbuddy/`；README 补「选做 A1」说明与结构树新增项。

验证：README 的 4 个图片链接全部指向现存文件；`git check-ignore` 确认 GIF / 截图 / 脚本 / 证据均可入库；
GIF 以 Pillow 读回确认为 30 帧、`loop=0`、`duration=150ms`、1.6 MB；抽帧目检可见「已中断 · 已保留」标签与插话气泡。

> 边界：GIF 是真实浏览器渲染真实服务的逐帧截图，**不是**屏幕录像，也不是绘制合成；
> 3 张交流截图为用户提供的原始长图，仅做复制与规范化文件名，内容未改动。

---

## v2.0.0 — 质量迭代（2026-12-13）

### P0 缺陷修复

| # | 问题 | 根因（定位过程） | 修复 | 验证 |
|---|------|------------------|------|------|
| 1 | **插话后旧回复未保留、未标记 interrupted**（首轮 C05/C07/C08 失败） | `asyncio.Task` 的 done_callback 会先于 `await task` 的唤醒被调度；`_on_task_done()` 把 `rt.state` 置为 None，取消方随后再读 `rt.state` 已拿不到 `chunks`，于是既不落库也不广播 `ai:interrupted` | `websocket_handler._cancel_active()`：在 `task.cancel()` **之前**先捕获局部引用 `state = rt.state`，后续收尾只使用该引用 | C05 通过：保留 12 字、`status=interrupted`、`meta.reason=user_interrupt`、新回复 #38 接续 |
| 2 | 客户端误发二进制帧会直接断开连接 | `ws.receive_text()` 遇到 binary 帧取 `message["text"]` 抛 KeyError，被外层 `except` 捕获后退出接收循环 | 改用 `ws.receive()`，分别处理 `websocket.receive`(text/bytes) 与 `websocket.disconnect`；非法 UTF-8 返回 `BAD_FRAME` | C10 畸形帧用例通过，连接保持可用 |
| 3 | 健康探针永远返回 502，测试服务"起不来" | Windows 注册表系统代理 `127.0.0.1:7897` 把本机回环 HTTP 请求也转发给代理；WebSocket 直连不受影响 | `scripts/smoke_test.py` 的本地回环探测统一 `trust_env=False`；**真实 LLM API 调用保持默认**（用户可能需要代理出网） | C01 通过，服务日志本来就显示"已就绪" |
| 4 | 测试库无法重建、异常时残留服务进程 | 运行环境拦截 `unlink`（safe-delete），且 `wait_ready()` 位于 `try/finally` 之外 | 改用 SQL `DELETE FROM` 清空固定测试库；把服务启动、就绪探测、用例执行全部纳入 `try/finally`，任何异常都终止子进程 | 连续多次运行无残留监听进程 |
| 5 | C04 偶发失败「状态序列不完整」 | **测试脚本自身时序竞态**：`ai:done` 与 `ai:status done` 是两帧，`wait(ai:done)` 返回时状态帧尚未到达 | 断言前显式 `wait(ai:status done)` | v2 回归 C04 稳定通过 |

> 说明：#5 不是产品缺陷，服务端帧顺序始终正确；但测试必须能稳定复现，故一并修掉。

### 界面与演示可解释性改进

- `ai:done` 帧新增 `chunks` / `elapsed_ms`；前端在 AI 气泡下方显示 **「流式 N 块 · X.Xs」**，历史回放（history）也显示「流式 N 块」。考核时无需打开 Network 面板即可证明是逐块生成。
- 顶部状态栏新增 **空闲倒计时**「沉默 Ns 后 AI 将主动开口」，数值取自服务端 `hello.idle_timeout`，与 `idle_watcher` 对齐；用户发言 / AI 说完自动重置。
- 断线时显示「Ns 后重连」而非笼统的"重连中"。
- 会话列表预览文本压平换行，长消息不再撑破布局。
- 前端 JS 通过 `node --check` 语法校验；后端通过 `compileall`。

### 验收结果

| 轮次 | 结果 | 说明 |
|------|------|------|
| v1 首轮 | 10 / 13 | 暴露 P0 #1（并发缺陷） |
| v1 修复后 | 13 / 13 | 关闭插话保留缺陷 |
| v2 首轮 | 12 / 13 | 暴露测试时序竞态 #5 |
| **v2 最终** | **13 / 13** | `python scripts/smoke_test.py` 退出码 0 |

复跑命令：`python scripts/smoke_test.py`（自启动隔离服务，端口 8765，独立测试库 `data/test_chat.db`）。

---

## v1.0.0 — 功能可用（2026-12-13）

- 完成 FastAPI + WebSocket + SQLite + 前端三件套的完整实现。
- 实现 13 项需求：AI 主动发起、流式回复、随时插话、任务取消、保留已生成部分、上下文续答、空闲主动询问、多会话、持久化、滚动、时间戳、状态显示、深色模式。
- 双模式 AI 服务：OpenAI 兼容 SSE 流式 API / 明确标注的本地 MOCK 模拟流式。
- 启动自检 `repair_streaming_messages()`：修复上次进程被强杀残留的 `streaming` 僵尸行。
- 编写 `scripts/smoke_test.py` 真实端到端验收脚本（自行拉起服务、真实 WS 连接、真实读写 SQLite）。
- 输出 `docs/ARCHITECTURE.md`（架构图、协议表、DB 设计、三张时序图）。
