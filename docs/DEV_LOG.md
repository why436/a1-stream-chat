# 开发过程记录（8 个阶段 × 5 点说明）

> 按约定的协作顺序记录，每阶段固定回答：①完成了什么 ②用了什么技术
> ③关键代码作用 ④如何验证 ⑤可能的错误与解决。
> 所有测试结果均为真实执行，失败项与根因一并保留。

---

## 第一步 · 分析需求，设计项目架构

**① 完成**：把 13 项需求逐条映射到实现机制；确定 WS JSON 协议（C→S 5 类 / S→C 12 类帧）、
两张表的字段与索引、AI 消息状态机、`active_tasks` 任务互斥模型；产出 `docs/ARCHITECTURE.md`
（前后端架构图、协议表、数据库设计、正常流式 / 插话中断 / 空闲询问三张 Mermaid 时序图）。

**② 技术**：分层架构设计、FastAPI + WebSocket 全双工、`asyncio.Task` 生命周期建模、
SQLite 状态机、Mermaid 图表。

**③ 关键设计（此时无代码）**：
- 服务端是唯一事实源，前端只渲染，重连后从 `history` 全量恢复；
- **`message:send` 复用为插话信号**，不新增 `interrupt` 专用帧 —— 服务端看到「有活跃任务」即判定插话，协议更简洁，天然支持"随时"；
- 打断用 `status=interrupted` 保留而非删除，供下一轮上下文使用。

**④ 验证**：逐条对照需求表检查「是否有对应机制 + 是否有代码落点 + 是否可测试」。

**⑤ 可能的错误与解决**：
- 若插话设计成独立帧，前端要维护"能否插话"状态，容易漏边界 → 复用 send 帧规避；
- 若上下文不显式标注打断位置，模型会重复已输出内容 → 规定 `build_messages()` 必须注入打断片段与用户新输入；
- 若消息顺序依赖时间戳，并发写入会乱序 → 规定以自增 `id` 为唯一顺序依据。

---

## 第二步 · 创建项目目录和文件

**① 完成**：建立 `frontend/ backend/ data/ docs/ scripts/ .github/workflows/`；
生成 `requirements.txt`、`.env.example`、`.gitignore`、`backend/__init__.py`、`data/.gitkeep`。

**② 技术**：Python 包结构、`python-dotenv` 配置约定、Git 忽略规则、GitHub Actions 目录约定。

**③ 关键代码作用**：
- `backend/__init__.py`：让 `uvicorn backend.main:app` 能从项目根稳定导入（Windows 下尤其重要）；
- `.gitignore`：排除 `.env`、`data/*.db`、`__pycache__`、日志与 GIF —— **密钥和本地聊天数据不会入库**；
- `.env.example`：所有可调参数带注释，`ALCHEMYST_API_KEY` 留空即进入模拟模式。

**④ 验证**：目录树检查；`python -m pip install -r requirements.txt` 后的导入检查（第四步执行）。

**⑤ 可能的错误与解决**：
- 缺 `__init__.py` 时不同 Python 版本对命名空间包行为不一致 → 显式补上；
- 用 `uvicorn[standard]` 在 Windows 上可能引入不支持的 `uvloop` → 依赖里只用 `uvicorn` + 显式 `websockets`。

---

## 第三步 · 逐个生成代码文件（7 个核心文件）

**① 完成**：`database.py`、`ai_service.py`、`websocket_handler.py`、`main.py`、
`index.html`、`style.css`、`app.js`，另加 `run.py`。

**② 技术**：aiosqlite + WAL、httpx SSE 流式、async generator + `asyncio.Task.cancel()`、
FastAPI `StaticFiles` 挂载、原生 DOM + CSS 变量主题。

**③ 关键代码作用**（可对照源码逐行讲，详见 `docs/DEFENSE.md`）：
- `database.append_message_content()`：`UPDATE content = content || ?`，**每个 chunk 都落库**，被打断也不丢；
- `ai_service.build_messages()`：把历史 + `[回复在此处被用户打断]` + 用户新输入拼成 LLM 上下文；
- `websocket_handler._cancel_active()`：`cancel()` → 等待收尾 → 定稿 `interrupted` → 返回已生成片段；
- `websocket_handler._generate()`：`async for delta` 逐块广播 + 落库；
- `app.js appendDelta()`：`textContent` 追加，不用 `innerHTML`（防 XSS）。

**④ 验证**：`python -m compileall -q backend scripts run.py` → 通过；`node --check frontend/app.js` → 通过；
`python -c "import backend.main"` → `IMPORT OK | mode=mock | db=chat.db | idle=12.0`。

**⑤ 可能的错误与解决**：
- 静态资源 `mount("/")` 若写在 `/ws` 之前会遮蔽 WebSocket 路由 → 放在文件最后注册；
- 前端若用 `innerHTML` 渲染用户输入会造成 XSS → 一律 `createElement` + `textContent`；
- 同步 `sqlite3` 会阻塞事件循环 → 用 aiosqlite。

---

## 第四步 · 安装依赖并运行项目

**① 完成**：安装 16 个包（fastapi 0.168 / uvicorn 0.56 / aiosqlite 0.22 / httpx 0.29 / websockets 15 / starlette 1.10 / pydantic 2.14 / python-dotenv 1.2 等）；
启动 `uvicorn backend.main:app --host 127.0.0.1 --port 8000`，日志显示
`Alchemyst AI 已就绪 | 模式=mock | 空闲阈值=12.0s`，浏览器可打开界面。

**② 技术**：uvicorn ASGI 服务器、lifespan 钩子（启动建表 + 启动空闲监控 / 关闭时取消任务）、Windows Git Bash。

**③ 关键代码作用**：`main.py lifespan` 保证数据库连接、后台监控协程与进程生命周期一致；
`repair_streaming_messages()` 在启动时修复上次强杀残留的 `streaming` 僵尸行。

**④ 验证**：`GET /api/health` → `{"status":"ok","mode":"mock",...}`；真实 WS 连接收到 `hello` 帧；首页/CSS/JS 均 200。

**⑤ 实际遇到的错误与解决（真实记录）**：
- **健康探针 502、误判"服务没起来"**：Windows 注册表系统代理 `127.0.0.1:7897` 劫持了本机回环 HTTP 请求；
  用 `httpx.get(..., trust_env=False)` 验证得到 200；测试脚本本地探测统一禁用环境代理，真实 API 调用仍保留默认（可能需要代理出网）。
- **`uvicorn` 可执行文件不在 PATH**：用 `python -m uvicorn ...` 而非裸命令。
- **测试库无法删除**：运行环境拦截 `unlink`，改为 SQL 清空固定测试库；并把服务启动/就绪探测纳入 `try/finally`，异常时也终止子进程，避免残留监听端口。

---

## 第五步 · 逐项测试全部功能

**① 完成**：编写 `scripts/smoke_test.py`（自启动隔离服务 → 真实 WS 收发帧 → `sqlite3` 直查库 → 输出 `docs/test_results.json`）；
设计 13 个用例覆盖 13 项需求。**首轮真实结果 10/13**，失败 C05 / C07 / C08。

**② 技术**：`websockets` 异步客户端、帧序号过滤的条件等待、子进程管理、SQLite 直查断言、直接 import `backend.ai_service` 做代码级验证。

**③ 关键代码作用**：C05 先等第 4 个 chunk 再发第二条消息（确保处于生成中途），
随后断言 `ai:interrupted` 的 `content` 非空、DB 同一行 `status=interrupted`、
`meta.interrupted_at == len(content)`、新回复 `message_id` 更大且内容体现打断位置。

**④ 验证**：完整输出见 `docs/TEST_REPORT.md`；最终 `python scripts/smoke_test.py` 退出码 0，**13/13 通过**。
关键证据：`C05 -> 旧任务取消成功：保留 12 字，DB status=interrupted，新回复 #38 已接续`。

**⑤ 实际错误与解决**：
- C05/C07/C08 失败 → 见第六步的 P0 并发缺陷；
- C04 偶发「状态序列不完整」→ `ai:done` 与 `ai:status done` 是两帧，测试需显式等待状态帧；
- C10 计数断言被 AI 空闲主动消息干扰 → 改为只统计 `role='user'` 的消息数。

---

## 第六步 · 修复问题并完善界面（v1 → v2）

**① 完成**：关闭 P0 并发缺陷；修复二进制帧处理、代理探针、测试库清理、测试时序竞态；
界面新增「流式 N 块 · X.Xs」标签、空闲倒计时、重连倒计时、会话预览清洗。产出 `docs/CHANGELOG.md`。

**② 技术**：`asyncio` 回调调度顺序分析、`WebSocket.receive()` 帧类型分派、CSS 变量主题、前端定时器。

**③ 关键代码作用（最值得在答辩时讲的修复）**：
`Task` 的 done_callback 会**先于** `await task` 的唤醒被调度，`_on_task_done()` 提前把 `rt.state` 置空，
导致取消方读不到 `chunks`。修复为在 `task.cancel()` **之前**先捕获局部引用 `state = rt.state`，
后续定稿与广播只使用该引用 —— 这正是"插话保留"功能能否成立的关键。

**④ 验证**：v2 回归 13/13；`compileall` + `node --check` 均通过；重启预览服务加载新代码。

**⑤ 可能的错误与解决**：
- 在被取消的任务内部做 `await` 收尾有二次取消风险 → 收尾统一交给"取消发起方"，任务内只 `raise`；
- 前端在 AI 回复时禁用输入框会破坏"随时插话" → 输入框永不禁用，只把按钮变成「插话发送」；
- 两个生成任务并发写同一条消息 → 先 `await` 旧任务收尾，再用 `asyncio.Lock` 启动新任务。

---

## 第七步 · 准备 GitHub 仓库及 README

**① 完成**：`README.md`（快速开始、两种模式、13 项功能清单、目录结构、手工验收清单、FAQ、推送命令、局限）、
`.github/workflows/ci.yml`（push 自动跑同一套真实验收）、`.gitignore` 复核、本地 Git 仓库初始化与提交。

**② 技术**：GitHub Actions、Markdown、Git 忽略规则、CI 中的 Python 3.11 + `compileall` + `smoke_test.py`。

**③ 关键代码作用**：CI 直接复用 `python scripts/smoke_test.py`，保证"本地能跑 = CI 能跑"；
README 把「无密钥 MOCK 模式」写在最前面，避免考核现场因为没密钥跑不起来。

**④ 验证**：`git status` 确认 `.env` 与 `data/*.db` 未被跟踪；CI 步骤与本地命令逐条一致。

**⑤ 可能的错误与解决**：
- 误提交 `.env` 泄露密钥 → `.gitignore` + README 双重提示；
- CI 上 `data/` 目录不存在 → `data/.gitkeep` 保证空目录入库；
- 本地能跑但 CI 502 → 探针已 `trust_env=False`；
- 未配置远程却执行 `git push` → README 只给命令模板，不代为推送。

---

## 第八步 · 整理项目技术架构和答辩讲解材料

**① 完成**：`docs/ARCHITECTURE.md`（架构图 / 协议 / DB / 三张时序图 / 流式原理 / 中断机制 / 异常矩阵）、
`docs/DEFENSE.md`（逐模块代码解读、必考原理、Q&A、演示脚本、**竞品对标三结论**）、
`docs/TEST_REPORT.md`、`docs/CHANGELOG.md`、`docs/GIF_GUIDE.md`、本文件。

**② 技术**：Mermaid 图、状态机说明、竞品基准对标（基于 OpenAI 官方流式/语音文档与主流产品界面观察）、验收标准追溯。

**③ 关键材料作用**：`DEFENSE.md` 按「文件 → 函数 → 为什么这么写 → 老师会追问什么」组织，
可直接对着源码讲解；`ARCHITECTURE.md` 的 §6.2 时序图是插话机制的标准答案。

**④ 验证**：把 13 项需求逐一指向一个代码位置与一个测试用例，确认无「只有文档没有实现」的条目；
验收标准、假设与局限在 README §10、TEST_REPORT §5 明确列出。

**⑤ 可能的错误与解决**：
- 只给代码不讲原理 → 每个模块配一段"对着代码讲"的说明；
- 把模拟模式说成真实 API 调用 → 全项目统一标注 MOCK，测试报告明确写出真实 API 链路**未实测**；
- 答辩时无法复现"等待主动询问" → 顶部倒计时 + `.env` 阈值可调 + GIF 分镜脚本给出时间控制。

---

## 阶段 8 之后 · 真实 API 交付闭环补记（2026-12-14）

以上 8 阶段记录的是 v2.2 时期的状态，其中「真实 API 链路未实测」是当时的**真实结论，不是遗漏**。
后续补齐过程与最终结论：

- ① 完成：智谱有效 Key 接入、`mode=api` 真实运行、8 项真实 API 验收全部通过、真实浏览器复核。
- ② 技术：`PROVIDER_PRESETS` 多服务商切换、`AsyncOpenAI` SSE 逐块、协议级 user 触发消息、直连代理策略与有界重试。
- ③ 关键代码：`backend/ai_service.py` 的 `build_messages()` / `_api_stream()` / `_classify()`，`scripts/api_test.py`。
- ④ 验证：`api_test.py` 8/8（真实）、`smoke_test.py` 13/13（MOCK）、`error_injection_test.py` 7/7（注入），三层分列。
- ⑤ 错误与解决：401 失效 Key → 换 Key；400/1214 → 补 user 触发消息；插话后 `Connection error.` → 直连 + 未产出前重试；测试脚本 `sys.path` 与竞态断言修正。四轮 ERROR→4/8→7/8→8/8 详见 `docs/TEST_REPORT.md` §7 与 `docs/CHANGELOG.md` v2.6.0。

---

## 答辩反馈整改 · 并发控制与会话归属（2026-12-14，v2.7.0）

- ① 完成：核查反馈属实后重构两层锁并发模型、统一客户端策略、修复前端会话串台、新增 6 项并发压力测试并接入 CI。
- ② 技术：`L1 rt.lock → L2 _registry_lock` 固定锁序；插话「落库→取消→启动」原子命令区；`_bindings` 唯一绑定真相源；帧 `session_id` 双端校验；`AIService._new_client()` 统一出站策略。
- ③ 关键代码：`backend/websocket_handler.py`（全量重构）、`backend/ai_service.py`、`frontend/app.js`、`scripts/concurrency_test.py`、`.github/workflows/ci.yml`。
- ④ 验证：并发专项 6/6（含 Playwright 浏览器层）、MOCK 回归 13/13、故障注入 7/7、真实智谱 API 8/8、真实模式浏览器 33 块流式 console 0 错误。
- ⑤ 错误与解决：首轮 4/6（广播快照后仍发旧帧 → 逐连接二次校验 + 断言以服务端确认帧为界）、次轮 5/6（`Client.wait` 漏传 `min_seq` 命中旧 history）、三轮 6/6；另修 `/api/models` 与流式客户端代理策略不一致导致 A00 偶发连接失败。详见 `docs/TEST_REPORT.md` §8、`docs/CONCURRENCY.md`。

---

## 真实截图反馈 · 空闲询问复述上一条回复（2026-12-14，v2.7.1）

- ① 完成：修复「同一段话重复两个气泡」，新增专项回归脚本并接入 CI，全量六层验收通过。
- ② 技术：OpenAI 兼容 `messages` 以 assistant 结尾会让模型续写复述；服务端主动触发必须无条件追加协议级 user 消息并显式禁止复述。
- ③ 关键代码：`backend/ai_service.py` 的 `build_messages()`（含 idle system 指令强化）、`scripts/idle_dedup_test.py`、`.github/workflows/ci.yml`。
- ④ 验证：结构 3 项 + 真实服务 1 项 = 4/4；真实 API 相似度 0.031 / 0.014；回归 13/13、7/7、6/6、8/8。
- ⑤ 错误与解决：先查 DB 排除前端重复渲染与闩锁失效，再一次性修上下文构造；未对 `trigger=user` 路径做任何改动，避免破坏多轮与插话续答。详见 `docs/TEST_REPORT.md` §9、`docs/CHANGELOG.md` v2.7.1。
