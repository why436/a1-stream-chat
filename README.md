# Alchemyst AI · 实时流式 AI 聊天系统

基于 **FastAPI + WebSocket + asyncio + SQLite** 的实时对话演示项目：AI 会主动开口、边想边说，
你可以在它说话的任何时刻插话，它会**立刻停下**，把已经说出口的话留在聊天记录里，再接上你的新问题继续聊。

> 本机已配置智谱 `glm-4.7` 真实 API 并完成 **8/8 真实模型验收**（绿色「API · glm-4.7」徽章）。
> 无密钥时仍自动进入**明确标注的本地模拟流式模式**（橙色徽章），不会冒充真实 API 调用。

> 本题选做 **四、AI 应用软件 · A1 实时流式 AI 聊天系统（Alchemyst AI）**。

---

## 实际运行演示（GIF · 循环播放）

![Alchemyst AI 实际运行演示：AI 主动发起 → 流式回复 → 用户插话中断并保留 → 深色模式 → 多会话切换](docs/demo.gif)

动图由 `scripts/make_demo_gif.py` 驱动**真实 Edge 浏览器**打开真实服务，逐帧 `screenshot()` 录制，
未绘制或合成任何界面元素；录制期间收到的 WebSocket 帧数与 `ai:chunk` 流式块计数见
`docs/demo_evidence.json`。复现：`pip install playwright pillow` → 启动服务 → `python scripts/make_demo_gif.py`。

---

## 1. 快速开始（Windows + VS Code）

```bash
# 1) 进入项目根目录（本 README 所在目录）
cd <项目根目录>

# 2) 建议创建虚拟环境（可选）
python -m venv .venv
.venv\Scripts\activate          # PowerShell: .venv\Scripts\Activate.ps1

# 3) 安装依赖
python -m pip install -r requirements.txt

# 4) 复制配置模板（不填密钥 = 模拟流式模式，可直接跑）
copy .env.example .env          # Git Bash: cp .env.example .env

# 5) 启动（任选其一）
python run.py
# 或
python -m uvicorn backend.main:app --host 127.0.0.1 --port 8000
```

浏览器打开 **http://127.0.0.1:8000**。
首次启动会自动创建 `data/chat.db` 及两张表，并自动新建一个会话由 AI 主动问候。

**演示建议**：把 `.env` 里的 `IDLE_TIMEOUT_SECONDS` 设为 `8`~`12`，
这样「用户沉默 → AI 主动询问」不用等太久；界面顶部有实时倒计时。

---

## 2. 运行模式、服务商配置与真实 API 接入

### 两种模式

| 模式 | 触发条件 | 行为 | 界面标识 |
|------|----------|------|----------|
| MOCK（降级） | 未配置任一 API Key，或任一 `*_MOCK=true` | 明确标注「本地模拟 · 未调用真实模型」的**占位流**：只回显输入、轮次、打断位置，按 3 字符切块逐块输出，用于离线验证 WebSocket 逐块推送 / 插话取消 / 持久化。**不产生语义回答、不伪装真实 AI** | 橙色「本地模拟 · 未配置 API Key」 |
| API（真实） | 配置了服务商 Key 且所有 `*_MOCK=false` | `openai.AsyncOpenAI` + `stream=True` 调用 OpenAI 兼容 `/chat/completions`，逐块消费 SSE 的 `delta.content`，每块立即经 WebSocket `ai:chunk` 下发并落库 | 绿色「API · 模型名」 |

`GET /api/health` 的 `mode` / `provider` / `mock_reason` 会说明当前模式与「为什么没走真实 API」；`hello` 帧同步下发，界面徽章与后端判定一致。

### 支持的服务商（OpenAI Chat Completion 协议 + Bearer Key + SSE 流式）

| `AI_PROVIDER` | 服务商 | API Key 变量 | 默认 Base URL | 默认模型 |
|---|---|---|---|---|
| `zhipu` | 智谱 BigModel | `ZHIPUAI_API_KEY`（兼容 `ZHIPU_API_KEY` / `GLM_API_KEY` / `BIGMODEL_API_KEY`） | `https://open.bigmodel.cn/api/paas/v4` | `glm-4.7`（可改 `ZHIPU_MODEL`） |
| `deepseek` | DeepSeek | `DEEPSEEK_API_KEY` | `https://api.deepseek.com` | `deepseek-chat`（可改 `DEEPSEEK_MODEL`） |
| `auto` | 按「填了哪个专属 Key」自动选择 | 上述任一 | 跟随选中预设 | 跟随选中预设 |

后端 `PROVIDER_PRESETS` 只描述**公开端点 / 模型名 / 环境变量名**，不含任何密钥；选中服务商后独占其 base/model，避免通用别名把请求打到错误端点。`GET /api/models` 会用真实 API 列出可用模型，判断配置的模型是否可调用（MOCK 下明确返回 `checked=false`，不伪造列表）。

### 在 VS Code 填写密钥（唯一需要本人操作的配置）

1. VS Code 打开项目根 **`.env`**（已存在，且被 `.gitignore` 排除，**不会入库**）。
2. 找到 `ZHIPUAI_API_KEY=`，把智谱 API Key **粘贴到等号后面**，不加引号、不留空格；保存。
   - **不要把密钥发到聊天窗口、截图、提交记录，也不要写进 `frontend/` 任何文件。**
3. 确认 `AI_PROVIDER=zhipu`、`ZHIPU_API_BASE=https://open.bigmodel.cn/api/paas/v4`、`ZHIPU_MODEL=glm-4.7`，且 `ZHIPU_MOCK=false` 等开关均为 `false`。
4. 重启服务：`python run.py`（`python-dotenv` 在后端启动时读取 `.env`）。
5. 验证：`GET /api/health` → `mode=api`、`provider=zhipu`、`mock_reason=""`；界面徽章变绿。

> **当前本机状态（2026-12-14，已闭环）**：`.env` 已填有效智谱 Key、`ZHIPU_MOCK=false`，
> 服务 `mode=api` / `provider=zhipu` / `glm-4.7`，界面绿色徽章；`/api/models` 真实查询到上游 13 个模型且 `available=true`。
> 首个 Key 曾返回 401（凭据失效）、第二个 Key 接入时又发现并修复了 3 个真实缺陷（见 `docs/CHANGELOG.md` v2.5.1 / v2.6.0），
> 最终 `python scripts/api_test.py` **8/8 通过**。排障过程与证据见 `docs/real_api_probe_results.json`；
> 配置模板 `.env.example` 不含任何密钥。

配置模板见 `.env.example`（**不含真实密钥**，可安全入库）。若改用 DeepSeek，把 `AI_PROVIDER` 改为 `deepseek` 并填 `DEEPSEEK_API_KEY` 即可，代码无需改动。官方端点若返回 400「模型不存在」，先访问 `/api/models` 查真实模型名，再改对应 `*_MODEL`。

密钥只经 `python-dotenv` 进入后端进程内存，由 SDK 放入 `Authorization: Bearer` 请求头；`/api/health`、`hello` 帧、日志、异常文本（经 `safe_text()` 脱敏）、数据库、前端 JS/HTML/CSS 均不含密钥。真实 API 模式下新建会话的 AI 主动问候、沉默后的主动询问都会各发起一次调用，**可能产生费用**。

### 测试分层（务必区分，不得混称「测试通过」）

| 层 | 命令 | 当前结果 | 说明 |
|---|---|---|---|
| 代码检查 | `python -m compileall -q backend scripts run.py` / `node --check frontend/app.js` | 通过 | 只证明语法正确 |
| 模拟模式回归 | `python scripts/smoke_test.py` | **13/13 通过** | 独立测试库 + 强制 MOCK，验证 WS / 插话 / 持久化等 13 项功能 |
| 注入测试（模拟故障） | `python scripts/error_injection_test.py` | **7/7 通过** | 本地假上游，验证 401 / 402 / 429 / 500 / 非 SSE / 空流 / 断连时错误帧明确且脱敏；**不是真实 API 测试** |
| 并发与会话归属专项 | `python scripts/concurrency_test.py` | **6/6 通过（本机含浏览器层）** | 多连接并发插话 / 双会话帧隔离 / 生成中快速切换 / 删除竞态 / 多连接广播一致 / Playwright 浏览器串台；结果 `docs/concurrency_test_results.json`，CI 上浏览器层明确 SKIPPED |
| 空闲复述缺陷回归 | `python scripts/idle_dedup_test.py --live` | **4/4 通过（结构 3 项 + 真实服务 1 项）** | 修「同一段话重复两个气泡」：`greeting`/`idle` 的 messages 末尾必须补禁止复述的协议级 user 消息；真实服务发问→定稿→静默触发 idle，断言相似度 < 0.6。结果 `docs/idle_dedup_results.json`，CI 只跑离线结构层 |
| 真实大模型 API 测试 | `python scripts/api_test.py` | **8/8 通过（真实智谱 glm-4.7）** | 配置+模型可用 / 连接且密钥不下发 / 真实 SSE 逐块 / 3 条不同输入动态回复 / 多轮上下文记忆「蓝鲸」 / 插话中断且无过期块 / 打断位置续答 / 重连历史保留。结果 `docs/api_test_results.json`（`status=EXECUTED`） |
| 真实 API 失败链路验证 | 直连上游 + WS 探针 + Playwright/Edge | **R01~R08 见 `docs/real_api_probe_results.json`** | 失效 Key 时期：3 次独立上游探测均 401；真实 WS 错误帧带 `code`/`hint`/`provider`/`partial_saved` 且不含密钥；浏览器显示中文 toast 与「生成失败」状态，console 0 错误。有效 Key 时期浏览器实测：绿色徽章、42 块真实流式回复、console 0 错误 |

> 诚实边界：以上 8/8 是**向智谱官方端点发起真实调用**的结果，不是模拟或注入测试；
> 模拟回归 13/13、注入测试 7/7、并发专项 6/6、空闲复述回归 4/4 属于另外四层，互不混称。
> 期间真实发生过 1 次 400/1214、2 次上游 `Connection error.`、1 次测试脚本竞态，
> 以及答辩反馈指出的并发锁不一致与前端会话串台（v2.7 重构，见 `docs/CONCURRENCY.md`），
> 均在 `docs/TEST_REPORT.md` §4/§6~§8 与 `docs/CHANGELOG.md` 如实记录并给出修复，
> 没有静默降级、没有删改失败记录、没有伪造任何结果。

### 环境变量一览

| 变量 | 默认值 | 说明 |
|------|--------|------|
| `AI_PROVIDER` | `auto` | `zhipu` / `deepseek` / `auto` |
| `ZHIPUAI_API_KEY` | 空 | 智谱密钥（另有 3 个等价名） |
| `ZHIPU_API_BASE` / `ZHIPU_MODEL` | 智谱官方端点 / `glm-4.7` | 智谱专属覆盖 |
| `DEEPSEEK_API_KEY` | 空 | DeepSeek 密钥 |
| `DEEPSEEK_API_BASE` / `DEEPSEEK_MODEL` | DeepSeek 官方端点 / `deepseek-chat` | DeepSeek 专属覆盖 |
| `DEEPSEEK_MOCK` / `ZHIPU_MOCK` / `ALCHEMYST_MOCK` / `AI_MOCK` | `false` | 任一为 true 强制降级并在徽章/`mock_reason` 标注（本机为 `false`，真实模式） |
| `AI_API_KEY` / `ALCHEMYST_API_KEY` | 空 | 通用别名（接任意 OpenAI 兼容端点） |
| `AI_BASE_URL` / `ALCHEMYST_API_BASE` | 跟随预设 | 通用端点覆盖 |
| `AI_MODEL` / `ALCHEMYST_MODEL` | 跟随预设 | 通用模型覆盖 |
| `IDLE_TIMEOUT_SECONDS` | `30` | 用户沉默多少秒后 AI 主动询问 |
| `MOCK_CHUNK_DELAY` | `0.06` | MOCK 每块间隔秒数 |
| `MAX_MESSAGE_LENGTH` | `2000` | 单条消息上限 |
| `CONTEXT_MESSAGE_LIMIT` | `20` | 构造上下文携带的最近消息条数 |
| `AI_REQUEST_TIMEOUT_SECONDS` | `60` | 真实 API 请求超时 |
| `AI_STREAM_RETRIES` | `3` | 上游瞬时故障在「尚未产出任何文本块」前的最大尝试次数；开始输出后绝不重试 |
| `AI_TRUST_ENV_PROXY` | `false`（直连） | 是否让上游请求遵循系统 `HTTP_PROXY`/`HTTPS_PROXY`；本机代理在插话取消后会短暂拒连 |
| `HOST` / `PORT` | `127.0.0.1` / `8000` | `python run.py` 监听配置 |
| `ALCHEMYST_DB_PATH` | `data/chat.db` | 测试隔离用，见自动化测试 |

---

## 3. 功能清单（13 项）

| # | 功能 | 怎么在界面上验证 |
|---|------|------------------|
| 1 | AI 主动发起对话 | 新建会话，AI 立刻流式问候，气泡标「AI 主动发起」 |
| 2 | 流式回复 | 发一条消息，文字逐块出现，气泡下方显示「流式 N 块 · X.Xs」 |
| 3 | 随时插话 | AI 回复时输入框**始终可输入**，按钮变成橙色「插话发送」 |
| 4 | 立即取消旧回复 | 插话后旧气泡立刻定格，不再增长 |
| 5 | 保留已生成部分 | 旧气泡保留文字并标「已中断 · 已保留」 |
| 6 | 依据打断位置 + 新输入续答 | 新回复会引用刚才被打断的内容与你的新话题 |
| 7 | 沉默后 AI 主动询问 | 顶部倒计时归零后，AI 主动流式发问，标「AI 主动询问」 |
| 8 | 多会话创建/切换 | 左侧「+ 新建会话」，点击切换；支持删除 |
| 9 | 完整历史持久化 | 刷新页面 / 关闭浏览器再打开，消息全部回来 |
| 10 | 历史滚动 | 消息多时可上下滚动；手动上翻会暂停自动滚动并出现「回到最新」 |
| 11 | 时间戳 | 每条气泡下方显示本地时间 |
| 12 | 状态显示 | 顶栏显示 思考中 / 正在回复 / 已完成 / 已打断 / 等待输入 |
| 13 | 深色模式 | 右上角图标切换，偏好写入 `localStorage` |

---

## 4. 项目结构

```
.
├── frontend/
│   ├── index.html        三栏骨架、状态栏、输入区
│   ├── style.css         CSS 变量主题、气泡、动效、响应式
│   └── app.js            WS 客户端、帧分发、流式 DOM 追加、重连
├── backend/
│   ├── main.py           FastAPI 入口、lifespan、静态托管、/ws
│   ├── database.py       aiosqlite、建表、启动自检、全部 SQL
│   ├── ai_service.py     上下文构造、SSE 流式解析、MOCK 模拟流
│   └── websocket_handler.py  连接管理、任务取消、插话、空闲监控
├── data/
│   ├── .gitkeep
│   └── chat.db           运行时自动生成（不入库）
├── docs/                 架构 / 测试报告 / 答辩 / 变更日志 / GIF 指南 / 开发日志
│   ├── demo.gif          实际运行演示动图（README 内嵌，已加白名单入库）
│   ├── demo_evidence.json 录制期间的真实 WebSocket 帧统计
│   └── screenshots/      3 张真实 AI 交流截图（README 最后一部分）
├── scripts/
│   ├── smoke_test.py     真实端到端验收脚本
│   └── make_demo_gif.py  真实浏览器逐帧录制演示动图
├── .github/workflows/ci.yml   GitHub Actions 自动跑验收
├── run.py                一键启动
├── requirements.txt
├── .env.example
└── .gitignore
```

---

## 5. 自动化测试（真实运行，非模拟）

```bash
python scripts/smoke_test.py
```

脚本会**自己启动一个隔离服务**（`127.0.0.1:8765`、独立库 `data/test_chat.db`、`idle=3s`），
用真实 WebSocket 客户端收发帧、用 `sqlite3` 直接查库校验，跑完自动关闭服务并写出
`docs/test_results.json`。最近一次结果：**13/13 通过**，详见 `docs/TEST_REPORT.md`。

连接已经运行的服务：`python scripts/smoke_test.py --external --url http://127.0.0.1:8000 --idle-wait 15`。

GitHub Actions 会在每次 push 自动执行同一套验收与并发专项（`.github/workflows/ci.yml`）。

另有三组脚本，五层测试的区分见 §2：

```bash
python scripts/error_injection_test.py   # 本地假上游：7 项 API 异常提示（非真实 API 测试）
python scripts/concurrency_test.py       # 并发锁序 / 插话原子性 / 会话串台：6 项压力测试
python scripts/idle_dedup_test.py --live # 空闲询问复述回归：结构 3 项 + 真实服务 1 项
python scripts/api_test.py               # 真实 API 8 项验收；非 mode=api 时明确拒绝执行
```

---

## 6. 技术原理速览

| 主题 | 一句话 | 详细 |
|------|--------|------|
| 前后端架构 | 浏览器只渲染，服务端是唯一事实源 | `docs/ARCHITECTURE.md` §2（含 Mermaid 架构图） |
| WebSocket 协议 | JSON 双向帧，`message:send` 同时是插话信号 | `docs/ARCHITECTURE.md` §4 |
| 数据库设计 | `sessions` + `messages`，消息状态机 `streaming → complete / interrupted` | `docs/ARCHITECTURE.md` §5 |
| AI 流式输出 | SSE 逐块读取，不等整段生成；每个 `await` 都是取消点 | `docs/ARCHITECTURE.md` §7 |
| 插话中断 | `asyncio.Task.cancel()` → `CancelledError` → 取消方定稿保留 → 重建上下文 → 新任务 | `docs/ARCHITECTURE.md` §6.2（时序图） |
| 空闲主动询问 | `idle_watcher` 每秒扫描，超时以 `trigger=idle` 启动生成；`awaiting_user_reply` 闩锁保证一轮沉默只问一次 | `docs/ARCHITECTURE.md` §6.3 |
| 并发控制与会话归属 | 两把锁固定锁序（会话命令锁 → 注册表锁），插话「取消+启动」同一临界区；帧带 `session_id` 双端校验 | `docs/CONCURRENCY.md`（缺陷清单 / 锁序图 / 6 项压力测试） |

**答辩讲解材料**：`docs/DEFENSE.md`（逐模块代码解读、常见追问、演示脚本、竞品对标结论）。
**演示动图**：`docs/demo.gif`（已生成，见文首）；手工录制方法 `docs/GIF_GUIDE.md`，自动化录制脚本 `scripts/make_demo_gif.py`。
**开发过程记录**：`docs/DEV_LOG.md`。

---

## 7. 手工验收清单（浏览器）

1. 打开首页 → 自动创建会话 → AI 主动流式问候。
2. 发「讲讲 WebSocket」→ 文字逐块出现，状态栏依次变化。
3. 在它说到一半时再发「等一下，换个话题」→ 旧气泡标「已中断 · 已保留」，新气泡接着说。
4. 点「+ 新建会话」→ 切回旧会话 → 历史（含中断标记）完整恢复。
5. 刷新页面 → 历史仍在。
6. 停止沉默，等倒计时归零 → AI 主动询问。
7. 切换深色模式 → 刷新后仍为深色。
8. 打开两个标签页 → 同一会话的消息会同步广播。
9. 断开服务端（Ctrl+C）→ 界面显示「Ns 后重连」；重启服务后自动恢复。
10. **验证是真流式、不是固定回复**：DevTools → Network → WS 可看到逐块 `ai:chunk` 帧。MOCK 降级模式下三条不同问题会明显标注「本地模拟 · 未调用真实模型」并只回显输入，不产生语义回答；填入密钥切到 API 模式后，同一位置应看到模型按实际输入生成不同的逐块回复。页面挂着不说话，AI 一轮沉默只主动问一次，状态栏会改为「已主动询问，等你回复」，不会刷屏。

---

## 8. 常见问题

| 现象 | 原因 / 解决 |
|------|-------------|
| `curl` / 健康探针返回 502，但服务日志显示已启动 | Windows 系统代理劫持了 `127.0.0.1` 的 HTTP 请求。浏览器访问通常正常；命令行用 `curl --noproxy 127.0.0.1 ...`，或把 `127.0.0.1,localhost` 加入 `NO_PROXY`。测试脚本已用 `trust_env=False` 规避 |
| 端口被占用 | 改 `PORT` / `--port`，或结束占用进程：`netstat -ano \| findstr :8000` 后 `taskkill /PID <pid> /F` |
| 页面能开但一直「连接中」 | 确认 `/ws` 路由可达；不要用 `file://` 直接打开 `index.html`，必须经 HTTP 服务 |
| 没有密钥却显示 API 模式 | 检查 `.env` 中各 `*_MOCK` 与 `*_API_KEY`，以及 `AI_PROVIDER`；改完需重启服务，用 `/api/health` 的 `mock_reason` 定位 |
| AI 输出太快来不及插话 | 调大 `MOCK_CHUNK_DELAY`（如 `0.12`） |
| 等不到 AI 主动询问 | 调小 `IDLE_TIMEOUT_SECONDS`（如 `8`）；**一轮沉默只问一次**，问过以后要等用户再发言才会重新计时，页面挂着不会刷屏 |
| 数据库残留「生成中」消息 | 服务启动时 `repair_streaming_messages()` 会自动修复，无需手工处理 |
| 模型名不存在 / 400 | 访问 `/api/models` 查上游真实模型列表，改对应 `ZHIPU_MODEL` / `DEEPSEEK_MODEL` 后重启 |
| `400 / 1214 messages 参数非法` | 智谱要求 `messages` 至少含一条 `user` 消息。本项目已在 `build_messages()` 为「AI 主动发起 / 空闲询问」补协议级触发消息（不落库、不显示），错误码 `AI_BAD_MESSAGES` 会给出明确提示 |
| 同一段话连续出现两个气泡 | v2.7.0 及之前 `build_messages()` 只在历史无 `user` 消息时补触发消息，idle 时请求以「上一条 assistant 完整回复」结尾，模型把它复述了一遍。**v2.7.1 起 `greeting`/`idle` 无条件在末尾追加明确禁止复述的协议级 user 消息**，实测相似度从 ≈1.0 降到 0.014~0.031 |
| 插话后偶发 `Connection error.` | Windows 系统代理在强关 SSE 流后可能短暂拒连。默认 `AI_TRUST_ENV_PROXY=false` 直连；需要代理时改 `true`。另有 `AI_STREAM_RETRIES=3`，仅在**尚未产出任何文本块**前重试，绝不重复已落库内容 |
| 真实 API 报错 | 前端按错误码显示明确提示（401 鉴权 / 402 余额 / 429 限流 / 5xx / 超时 / 非 SSE 等）与修复建议，已生成部分标 `interrupted` 并落库；检查密钥、基地址、模型名与网络，**系统不会静默降级伪造成功** |

---

## 9. 提交与推送（考核要求）

考核题目「提交要求」规定：创建**个人 Git 仓库**，提交源码、配置、运行结果及各题要求的材料，
**保留真实开发提交记录**，仓库权限设为 **public**，考核结束前在群里给出仓库网址。

```bash
# 1) 配置本人身份（提交记录须为本人，勿用占位身份）
git config user.name  "你的 GitHub 用户名"
git config user.email "你的 GitHub 绑定邮箱"

# 2) 在 GitHub 网页端新建 public 仓库后关联并推送
git remote add origin https://github.com/<你的用户名>/<仓库名>.git
git branch -M main
git push -u origin main
```

**本项目实际仓库（public）：https://github.com/why436/a1-stream-chat**
已于 2026-12-14 推送 `main`，保留远端「初始提交」与本地 18 个真实开发提交（含一次合并提交），
GitHub Actions 自动验收已随 push 触发；考核结束前在群里给出上述网址即可。

- `.gitignore` 排除 `.env`、`data/*.db`、`__pycache__`、日志与临时 GIF/视频；
  唯一例外 `docs/demo.gif` 已加白名单（否则推送后 README 内嵌动图会 404、无法播放）。
- 仓库不含任何 API 密钥；默认 MOCK 模式，考核人员无需密钥即可运行。
- 推送前请确认文末 3 张 AI 交流截图为**本人真实记录**。
- 推送后在群里提交 `https://github.com/why436/a1-stream-chat` 供审阅。

---

## 10. 已知局限

- 单进程内存任务表与两层锁（`rt.lock` / `_registry_lock`）：多 worker / 多机部署需引入 Redis 等外部协调，本项目定位为单机教学与考核演示；锁序与边界见 `docs/CONCURRENCY.md` §6。
- 上下文取最近 20 条消息，未做 token 预算与长对话摘要压缩。
- 无用户认证与多租户隔离。
- MOCK 降级流只是明确标注的**占位流**（回显输入 / 轮次 / 打断位置），不产生语义回答、不伪装真实 AI；真实 API 链路已在**智谱 glm-4.7** 上完成 8/8 真实验收，但 DeepSeek 分支与其他模型仅做预设级离线探测，未逐一真实调用（分层见 §2，详见 `docs/TEST_REPORT.md` §5~7）。

---

## 11. 与 AI 的真实交流记录（3 张截图）

> 按考核题目「提交要求」第 2 条，本部分置于 README **最后一部分**。
> 3 张均为本人与 AI 的真实对话长截图（原图存于 `docs/screenshots/`，未修改、未合成、未伪造），
> 每张都同时包含本人提出的思路、判断或改进方案以及 AI 的回复，用于体现独立思考。
> 长图请在页面中滚动查看。

### 11.1 架构设计：从初步技术选型到分层方案

本人先给出 FastAPI / WebSocket / 原生前端 / SQLite 的初步选型与串行架构思路，
AI 回复展开五层划分、依赖倒置与 framework-agnostic 核心逻辑，并给出分层架构图；
本项目 `backend/` 四模块拆分沿用了这一分层思路。

![真实交流记录 1 · 架构设计](docs/screenshots/01-architecture-design.jpg)

### 11.2 插话中断：主动发现并发问题并提出取消方案

本人主动指出「AI 生成长回复时用户插话，旧回复会继续生成、新旧混杂」这一核心风险，
并提出「asyncio 异步任务 + 每会话记录当前任务 + 新消息到达时取消旧任务」的初步方案；
AI 回复进一步讨论代际失效、单一出口与并发临界区。
对应实现见 `websocket_handler.py::_cancel_active`，以及 `docs/CHANGELOG.md` 里 v1→v2 的并发缺陷修复。

![真实交流记录 2 · 插话中断机制](docs/screenshots/02-interruption-mechanism.jpg)

### 11.3 测试与优化：主动设计异常场景而非只做功能测试

本人在第一版完成后明确「不想只进行普通的功能测试，还希望验证异常情况是否可靠」，
并逐项列出待测功能与异常场景；AI 回复给出测试设计 v2 与 README 报告模板建议。
落地结果见 `scripts/smoke_test.py` 的 13 个真实 WebSocket 用例与 `docs/TEST_REPORT.md`。

![真实交流记录 3 · 测试与优化](docs/screenshots/03-testing-and-optimization.jpg)
