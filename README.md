# Alchemyst AI · 实时流式 AI 聊天系统

基于 **FastAPI + WebSocket + asyncio + SQLite** 的实时对话演示项目：AI 会主动开口、边想边说，
你可以在它说话的任何时刻插话，它会**立刻停下**，把已经说出口的话留在聊天记录里，再接上你的新问题继续聊。

> 无大模型密钥也能完整演示：系统自动进入**明确标注的本地模拟流式模式**，
> 界面顶部显示「本地模拟流式」徽章，不会冒充真实 API 调用。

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

## 2. 两种运行模式

| 模式 | 触发条件 | 行为 | 界面标识 |
|------|----------|------|----------|
| MOCK（默认） | `ALCHEMYST_API_KEY` 为空，或 `ALCHEMYST_MOCK=true` | 本地规则模板按词组切块，经 `await asyncio.sleep` 逐块输出；**复现真实时序与取消点，但不调用任何外部 API** | 橙色「本地模拟流式」 |
| API | 配置了密钥且 `ALCHEMYST_MOCK=false` | 调用 OpenAI 兼容 `/chat/completions`（`stream=true`），逐行解析 SSE 的 `delta.content` | 绿色「API · 模型名」 |

### 切换到真实 API

编辑 `.env`（该文件已在 `.gitignore` 中，**不会入库**）：

```ini
ALCHEMYST_API_KEY=sk-你的密钥
ALCHEMYST_API_BASE=https://api.openai.com/v1   # DeepSeek / 通义兼容端点 / Ollama 亦可
ALCHEMYST_MODEL=gpt-4o-mini
ALCHEMYST_MOCK=false
```

重启服务后 `/api/health` 的 `mode` 应变为 `api`。
代码里没有硬编码密钥，全部经 `python-dotenv` 从环境变量读取；
`hello` 帧下发的模式信息也**不包含密钥**。

### 环境变量一览

| 变量 | 默认值 | 说明 |
|------|--------|------|
| `ALCHEMYST_API_KEY` | 空 | API 密钥；为空即进入 MOCK |
| `ALCHEMYST_API_BASE` | `https://api.openai.com/v1` | OpenAI 兼容基地址 |
| `ALCHEMYST_MODEL` | `gpt-4o-mini` | 模型名 |
| `ALCHEMYST_MOCK` | `false` | 强制 MOCK 开关 |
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
├── scripts/smoke_test.py 真实端到端验收脚本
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
| 空闲主动询问 | `idle_watcher` 每秒扫描，超时以 `trigger=idle` 启动生成 | `docs/ARCHITECTURE.md` §6.3 |

**答辩讲解材料**：`docs/DEFENSE.md`（逐模块代码解读、常见追问、演示脚本、竞品对标结论）。
**演示 GIF 制作**：`docs/GIF_GUIDE.md`。**开发过程记录**：`docs/DEV_LOG.md`。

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

---

## 8. 常见问题

| 现象 | 原因 / 解决 |
|------|-------------|
| `curl` / 健康探针返回 502，但服务日志显示已启动 | Windows 系统代理劫持了 `127.0.0.1` 的 HTTP 请求。浏览器访问通常正常；命令行用 `curl --noproxy 127.0.0.1 ...`，或把 `127.0.0.1,localhost` 加入 `NO_PROXY`。测试脚本已用 `trust_env=False` 规避 |
| 端口被占用 | 改 `PORT` / `--port`，或结束占用进程：`netstat -ano \| findstr :8000` 后 `taskkill /PID <pid> /F` |
| 页面能开但一直「连接中」 | 确认 `/ws` 路由可达；不要用 `file://` 直接打开 `index.html`，必须经 HTTP 服务 |
| 没有密钥却显示 API 模式 | 检查 `.env` 中 `ALCHEMYST_MOCK` 与 `ALCHEMYST_API_KEY`，改完需重启服务 |
| AI 输出太快来不及插话 | 调大 `MOCK_CHUNK_DELAY`（如 `0.12`） |
| 等不到 AI 主动询问 | 调小 `IDLE_TIMEOUT_SECONDS`（如 `8`），注意冷却时间为阈值的 2 倍 |
| 数据库残留「生成中」消息 | 服务启动时 `repair_streaming_messages()` 会自动修复，无需手工处理 |
| 真实 API 报错 | 前端会收到 `AI_UPSTREAM_ERROR` 并保留已生成部分；检查密钥、基地址、模型名与网络，**系统不会静默降级伪造成功** |

---

## 9. 推送到 GitHub

```bash
git init
git add .
git commit -m "feat: Alchemyst AI real-time streaming chat system"
git remote add origin https://github.com/<你的用户名>/alchemyst-ai.git
git branch -M main
git push -u origin main
```

`.gitignore` 已排除 `.env`、`data/*.db`、`__pycache__`、日志与 GIF/视频产物，
**密钥和本地聊天数据不会被提交**。

---

## 10. 已知局限

- 单进程内存任务表：多 worker / 多机部署需引入 Redis 等外部协调，本项目定位为单机教学与考核演示。
- 上下文取最近 20 条消息，未做 token 预算与长对话摘要压缩。
- 无用户认证与多租户隔离。
- MOCK 模式是规则模板，不具备语义理解，仅用于验证流式 / 中断链路；真实 API 链路在本机无密钥，**未做真实调用验证**（详见 `docs/TEST_REPORT.md` §5）。
