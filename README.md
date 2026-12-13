# Alchemyst AI · 实时流式 AI 聊天系统

基于 **FastAPI + WebSocket + asyncio + SQLite** 的实时对话演示项目：AI 会主动开口、边想边说，
你可以在它说话的任何时刻插话，它会**立刻停下**，把已经说出口的话留在聊天记录里，再接上你的新问题继续聊。

> 无大模型密钥也能完整演示：系统自动进入**明确标注的本地模拟流式模式**，
> 界面顶部显示「本地模拟流式」徽章，不会冒充真实 API 调用。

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

## 2. 两种运行模式与真实 API 配置

| 模式 | 触发条件 | 行为 | 界面标识 |
|------|----------|------|----------|
| MOCK（默认） | 未配置 API Key，或 `ALCHEMYST_MOCK` / `AI_MOCK=true` | 本地**确定性规则**：按输入关键词、句式、历史轮次生成不同回复，按 3 字符切块逐块输出；**不调用任何外部 API、不具备语义理解** | 橙色「本地模拟流式」 |
| API | 已配置密钥且两个 MOCK 开关均为 `false` | 调用 OpenAI 兼容 `/chat/completions`（`stream=true`），逐行解析 SSE 的 `delta.content`，每块立即经 WebSocket `ai:chunk` 下发并落库 | 绿色「API · 模型名」 |

`GET /api/health` 的 `mode` 与 `mock_reason` 会直接说明当前模式及「为什么没走真实 API」；`hello` 帧同样下发，界面徽章与后端判定始终一致。

### 需要的配置项

项目原生命名是 `ALCHEMYST_*`，同时支持通用命名，两套等价、任选其一（`ALCHEMYST_*` 优先）：

| 作用 | 项目原生命名 | 通用别名 | 必填 | 默认值 |
|------|--------------|----------|------|--------|
| API 密钥 | `ALCHEMYST_API_KEY` | `AI_API_KEY` | 真实模式必填 | 空 → 自动 MOCK |
| 接口基地址 | `ALCHEMYST_API_BASE` | `AI_BASE_URL` | 建议 | `https://api.openai.com/v1` |
| 模型名 | `ALCHEMYST_MODEL` | `AI_MODEL` | 建议 | `gpt-4o-mini` |
| 强制模拟开关 | `ALCHEMYST_MOCK` | `AI_MOCK` | 否 | `false` |

接口必须兼容 OpenAI `/chat/completions` 且支持 `stream=true` 的 SSE 流式返回；若上游不支持流式或调用失败，项目会显式报错，**不会用固定回复伪装成真实 AI**。

### 切换到真实 API（5 步）

1. 在**项目根 `.env`**（已被 `.gitignore` 排除，不会入库）填入真实密钥，保持 `ALCHEMYST_MOCK=false`；**不要把密钥贴进聊天、截图、提交记录，也不要写进 `frontend/` 任何文件**。
2. 按服务商文档确认 `ALCHEMYST_API_BASE` 与 `ALCHEMYST_MODEL`；模板见 `.env.example`（不含真实密钥）。
3. 重启服务：`python run.py`（`python-dotenv` 在后端启动时读取 `.env`）。
4. 验证模式：`GET /api/health` → `mode=api`、`mock_reason=""`；界面徽章变绿。
5. 跑真实模型验收：`python scripts/api_test.py`（5 项：连接 / 流式连续对话 / 上下文 / 插话中断 / 中断续答），结果写入 `docs/api_test_results.json`。脚本在 `mode=mock` 时会**明确拒绝执行**，不产生假成功结果。

密钥只经 `python-dotenv` 进入后端进程内存，用于 `Authorization: Bearer` 请求头；`/api/health`、`hello` 帧、日志、数据库、前端 JS/HTML/CSS 均不含密钥。真实 API 模式下新建会话的 AI 主动问候也会发起一次调用，**可能产生费用**。

> 诚实边界：真实 API 链路的代码已实现，但本机无密钥，**从未实测**；所有已记录的 13 项验收均在明确标注的 MOCK 模式下完成。

### 环境变量一览

| 变量（括号为等价别名） | 默认值 | 说明 |
|------|--------|------|
| `ALCHEMYST_API_KEY`（`AI_API_KEY`） | 空 | API 密钥；为空即进入 MOCK |
| `ALCHEMYST_API_BASE`（`AI_BASE_URL`） | `https://api.openai.com/v1` | OpenAI 兼容基地址 |
| `ALCHEMYST_MODEL`（`AI_MODEL`） | `gpt-4o-mini` | 模型名 |
| `ALCHEMYST_MOCK`（`AI_MOCK`） | `false` | 强制 MOCK 开关 |
| `IDLE_TIMEOUT_SECONDS` | `30` | 用户沉默多少秒后 AI 主动询问 |
| `MOCK_CHUNK_DELAY` | `0.06` | MOCK 每块间隔秒数（越小越快） |
| `MAX_MESSAGE_LENGTH` | `2000` | 单条消息上限 |
| `CONTEXT_MESSAGE_LIMIT` | `20` | 构造上下文携带的最近消息条数 |
| `HOST` / `PORT` | `127.0.0.1` / `8000` | `python run.py` 使用的监听配置 |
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

GitHub Actions 会在每次 push 自动执行同一套验收（`.github/workflows/ci.yml`）。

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
10. **验证不是死数据**：连发三条不同问题（如「讲讲 WebSocket 握手」「今天天气怎么样」「用一句话解释 SQLite 事务」），回复的主题、句式与「第 N 轮 / 上一轮话题」都会随之变化；DevTools → Network → WS 可看到逐块 `ai:chunk` 帧。另：页面挂着不说话，AI 一轮沉默只主动问一次，状态栏会改为「已主动询问，等你回复」，不会刷屏。

---

## 8. 常见问题

| 现象 | 原因 / 解决 |
|------|-------------|
| `curl` / 健康探针返回 502，但服务日志显示已启动 | Windows 系统代理劫持了 `127.0.0.1` 的 HTTP 请求。浏览器访问通常正常；命令行用 `curl --noproxy 127.0.0.1 ...`，或把 `127.0.0.1,localhost` 加入 `NO_PROXY`。测试脚本已用 `trust_env=False` 规避 |
| 端口被占用 | 改 `PORT` / `--port`，或结束占用进程：`netstat -ano \| findstr :8000` 后 `taskkill /PID <pid> /F` |
| 页面能开但一直「连接中」 | 确认 `/ws` 路由可达；不要用 `file://` 直接打开 `index.html`，必须经 HTTP 服务 |
| 没有密钥却显示 API 模式 | 检查 `.env` 中 `ALCHEMYST_MOCK` 与 `ALCHEMYST_API_KEY`，改完需重启服务 |
| AI 输出太快来不及插话 | 调大 `MOCK_CHUNK_DELAY`（如 `0.12`） |
| 等不到 AI 主动询问 | 调小 `IDLE_TIMEOUT_SECONDS`（如 `8`）；**一轮沉默只问一次**，问过以后要等用户再发言才会重新计时，页面挂着不会刷屏 |
| 数据库残留「生成中」消息 | 服务启动时 `repair_streaming_messages()` 会自动修复，无需手工处理 |
| 真实 API 报错 | 前端会收到 `AI_UPSTREAM_ERROR` 并保留已生成部分；检查密钥、基地址、模型名与网络，**系统不会静默降级伪造成功** |

---

## 9. 提交与推送（考核要求）

考核题目「提交要求」规定：创建**个人 Git 仓库**，提交源码、配置、运行结果及各题要求的材料，
**保留真实开发提交记录**，仓库权限设为 **public**，考核结束前在群里给出仓库网址。

```bash
# 1) 配置本人身份（提交记录须为本人，勿用占位身份）
git config user.name  "你的 GitHub 用户名"
git config user.email "你的 GitHub 绑定邮箱"

# 2) 在 GitHub 网页端新建 public 仓库后关联并推送
git remote add origin https://github.com/<你的用户名>/alchemyst-ai.git
git branch -M main
git push -u origin main
```

- `.gitignore` 排除 `.env`、`data/*.db`、`__pycache__`、日志与临时 GIF/视频；
  唯一例外 `docs/demo.gif` 已加白名单（否则推送后 README 内嵌动图会 404、无法播放）。
- 仓库不含任何 API 密钥；默认 MOCK 模式，考核人员无需密钥即可运行。
- 推送前请确认文末 3 张 AI 交流截图为**本人真实记录**。
- 推送后在群里提交 `https://github.com/<你的用户名>/alchemyst-ai` 供审阅。

---

## 10. 已知局限

- 单进程内存任务表：多 worker / 多机部署需引入 Redis 等外部协调，本项目定位为单机教学与考核演示。
- 上下文取最近 20 条消息，未做 token 预算与长对话摘要压缩。
- 无用户认证与多租户隔离。
- MOCK 模式是确定性规则模拟（关键词 + 句式 + 上下文轮次），并非大模型、不具备语义理解；它能让不同问题得到不同回复，但内容仍是本地拼装。真实 API 链路在本机无密钥，**未做真实调用验证**（详见 `docs/TEST_REPORT.md` §5）。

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
