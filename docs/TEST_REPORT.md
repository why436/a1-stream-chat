# 实际运行测试报告

> 本报告只记录**真实执行过**的命令与结果。机器可读原始结果见 `docs/test_results.json`
> （由 `scripts/smoke_test.py` 每次运行自动覆盖写入）。**未执行、未验证的内容在文末明确列出。**

## 1. 测试环境（实测）

| 项 | 值 |
|----|----|
| OS | Windows（win32） |
| Python | 3.13.14（WorkBuddy 内置解释器） |
| 依赖 | fastapi 0.168.0 / starlette 1.10.0 / uvicorn 0.56.0 / aiosqlite 0.22.1 / httpx 0.29.0 / websockets 15.0.1 / python-dotenv 1.2.4 |
| 安装命令 | `python -m pip install -r requirements.txt` → `Successfully installed ...` |
| 语法检查 | `python -m compileall -q backend scripts run.py` → 通过；`node --check frontend/app.js` → `JS SYNTAX OK` |
| 运行模式 | **MOCK**（未配置 `ALCHEMYST_API_KEY`，`.env` 中 `ALCHEMYST_MOCK=true`；界面显示「本地模拟流式」徽章） |
| 隔离服务 | 测试脚本自启动 `uvicorn` 于 `127.0.0.1:8765`，`IDLE_TIMEOUT_SECONDS=3`、`ALCHEMYST_DB_PATH=data/test_chat.db` |
| 最近一次运行 | 2026-12-13 19:10:42 |

## 2. 执行命令

```bash
python scripts/smoke_test.py
# 退出码 0
```

脚本会：启动隔离服务 → 轮询 `/api/health` → 建立真实 WebSocket 连接 → 收发真实 JSON 帧 →
用 `sqlite3` 直接查询数据库校验落库结果 → 关闭服务 → 写 `docs/test_results.json`。

## 3. 逐项结果（13/13 通过）

| 用例 | 验证内容 | 实测输出 | 结果 |
|------|----------|----------|------|
| C01 | 静态资源 + 健康检查 | 首页/CSS/JS 均 200，`/api/health mode=mock` | PASS |
| C02 | WS 握手与模式标识 | `hello: mode=mock, model=local-mock-stream, idle_timeout=3.0s` | PASS |
| C03 | AI 主动发起 + 流式 | 空会话自动触发 greeting，**44 个增量块 / 130 字**，chunk 拼接 == 最终内容 | PASS |
| C04 | 用户消息流式 / 状态机 / 时间戳 | `thinking→streaming→done` 齐全，**52 块**，时间戳 `2026-12-13T11:10:30` | PASS |
| C05 | **插话取消 + 保留 + 续答** | 旧任务取消成功：**保留 12 字**，DB `status=interrupted`，`meta.reason=user_interrupt`，新回复 **#38** 接续 | PASS |
| C06 | 上下文重建 | 直接调用 `AIService.build_messages()`，生成 4 条上下文，含「被打断」标记与用户新输入 | PASS |
| C07 | 多会话创建/切换 | 会话数=2，切回 A 恢复 **7 条消息**（含 interrupted），B 独立为空 | PASS |
| C08 | 断线重连 + 持久化 | 关闭 WS 后重连，完整恢复 7 条消息，中断标记仍在，`test_chat.db` 存在 | PASS |
| C09 | 时间戳 / 顺序 / 状态 | 7 条消息 ISO 时间戳合法，自增 id 严格递增，状态值合法 | PASS |
| C10 | 异常输入 | 空消息、纯空白、2500 字符超长、未知帧类型、畸形 JSON、不存在的会话、心跳共 7 项均正确响应；用户历史未被污染 | PASS |
| C11 | 空闲主动询问 | 静默 6s（阈值 3s）后 AI 主动流式询问，且该会话 `role='user'` 消息数为 0；再静默 15s，AI 消息数保持 2（greeting + 1 次询问），不刷屏 | PASS |
| C12 | 深色模式 / 界面 | CSS 变量 + `localStorage` 持久化 + `textContent` 防 XSS + 重连逻辑在源码中确认 | PASS |
| C13 | 数据库结构 | `journal_mode=wal`，sessions 4 列 / messages 7 列，`idx_messages_session_id` 索引存在 | PASS |

### C05 的关键证据（最核心的考点）

```
[PASS] C05 插话取消任务 / 保留已生成部分 / 续答
       -> 旧任务取消成功：保留 12 字，DB status=interrupted，新回复 #38 已接续
```

测试步骤：先发送一条消息并**等到第 4 个 chunk 才发第二条消息**（确保处于生成中途），
随后断言：收到 `ai:interrupted` 且 `content` 非空 → 数据库同一行 `status=interrupted`、
`content` 与广播一致、`meta.interrupted_at == len(content)` → 新的 `ai:done` 的 `message_id` 更大且内容体现被打断位置。

## 4. 迭代过程中的真实失败记录（未隐瞒）

| 轮次 | 结果 | 失败项与根因 |
|------|------|--------------|
| 首次 | 10/13 | C05/C07/C08 失败：done_callback 先清空 `rt.state`，中断保留失效；C05 等待 `ai:interrupted` 超时 |
| 第 2 次 | 13/13 | 修复 `_cancel_active` 先捕获 state 引用后通过 |
| 第 3 次（v2 首轮） | 12/13 | C04 失败：测试脚本在 `ai:status done` 帧到达前就断言状态序列（测试自身竞态） |
| **第 4 次（最终）** | **13/13** | 显式等待状态帧后稳定通过 |

另有两次**环境层**失败及处理：
1. 健康探针返回 502 → Windows 系统代理劫持本机回环请求 → `trust_env=False`。
2. 测试库删除被沙箱拦截 → 改用 SQL 清库 + `try/finally` 保证子进程终止。

详见 `docs/CHANGELOG.md`。

## 5. 明确未验证 / 局限（重要，不做任何虚构）

- **真实大模型 API 已在智谱 `glm-4.7` 上完成 8/8 验收**（见 §7 与 `docs/api_test_results.json`）。
  边界：DeepSeek 预设、其他模型、超高并发、极端长上下文未逐一真实调用；C12 是静态源码检查。
- **C12 是静态源码检查**，不是浏览器渲染截图验证。深色模式 / 布局 / 动效建议在浏览器中手工确认
  （README 提供手工验收清单）。
- **多标签页广播、超长会话、并发压力**未做专项压测；架构上按 `session_id` 互斥，定位为单机教学演示系统。
- 测试使用隔离库 `data/test_chat.db`，演示库 `data/chat.db` 的界面数据需人工在浏览器中使用，不在自动化断言范围内。

## 6. 真实 API 接入实测记录（2026-12-14，不虚构成功）

密钥只写入被 `.gitignore` 排除的 `.env`，未打印到聊天/日志、未入库、未出现在任何 WS 帧中
（`key_leaked=false`）。以下均为真实执行结果，机器可读证据见 `docs/real_api_probe_results.json`。

| 编号 | 检查 | 结果 |
|------|------|------|
| R01 | 填写后切真实模式 | **PASS** — `/api/health` `mode=api, provider=zhipu, model=glm-4.7, mock_reason=""`；`git check-ignore .env` 命中 |
| R02 | `/api/models` 查上游 | **FAIL** — `checked=false, code=AI_AUTH_FAILED`，HTTP 401 |
| R03 | 直连上游 `/models`（`trust_env` 关/开各一次） | **FAIL** — 两次均 401 同一消息，排除本地代码与 Windows 系统代理因素 |
| R04 | 直连上游 `/chat/completions` 最小化调用 | **FAIL** — 401 同一消息，排除端点权限/模型名因素 |
| R05 | `python scripts/api_test.py` | **ERROR 中断** — A00 FAIL、A01 PASS（`hello.mode=api` 且未下发密钥字段）、A02 起被 `AI_AUTH_FAILED` 错误帧中断；当次写出 `status=ERROR, cases=[]`，原始 reason 留存于本表与 `docs/real_api_probe_results.json`。恢复演示模式后再次执行该脚本会按守门逻辑把 `docs/api_test_results.json` 覆写为 `status=REFUSED`（当前文件内容） |
| R06 | 真实上游失败时的 WS 链路 | **PASS** — 10 帧中 `error` 带 `code=AI_AUTH_FAILED` / 中文 `hint` / `provider=zhipu` / `partial_saved=false`；生成中消息标 `interrupted`；**没有静默降级为 MOCK，没有伪造成功** |
| R07 | 真实浏览器错误提示 | **PASS** — Playwright + Edge headless：绿色「API · glm-4.7」徽章、中文错误 toast（原因 + 处理建议）、状态栏「生成失败 · API Key 无效或未授权」、console error=0 |
| R08 | 演示可用性恢复 | **PASS** — `.env` 显式 `ZHIPU_MOCK=true` 后重启，`mock_reason` 明确写明手动开启；清理 5 个探针会话后 `session_count=0`，首页 200；`smoke_test.py` 仍 13/13 |

**结论**：本次实测证明的是**配置链路、密钥隔离、真实上游失败时的结构化错误处理与前端提示**；
上游凭据失效导致真实模型生成链路仍无成功结论。这是当前唯一未关闭的验收缺口，
不通过伪造结果或静默降级来掩盖。取得有效 Key 后按 §2 说明改两处配置并重启，再跑 `api_test.py`。

## 7. 真实 API 8 项验收最终结果（2026-12-14，8/8 通过）

有效智谱 Key（`id.secret` 格式）填入 `.env`、`ZHIPU_MOCK=false`，`mode=api, model=glm-4.7`，
`/api/models` 真实返回 13 个模型且 `available=true`。以下为 `python scripts/api_test.py`
一次完整执行的真实输出摘要，原始记录见 `docs/api_test_results.json`（`status=EXECUTED`）。

| 编号 | 验收项 | 真实结果 |
|------|--------|----------|
| A00 | 配置 + 模型真实可用 | PASS — `base=https://open.bigmodel.cn/api/paas/v4`，上游 13 个模型 |
| A01 | 真实连接与密钥不下发 | PASS — `hello.mode=api`，帧内无密钥字段 |
| A02 | 真实流式（逐块，非一次性） | PASS — **61 块 / 113 字 / 首末块间隔 0.37s**，拼接与定稿一致 |
| A03 | 不同输入 → 动态回复 | PASS — 3 条不同主题得到 3 条互不相同回复（44/64/32 字），均非模拟占位文本 |
| A04 | 连续多轮上下文 / 语义记忆 | PASS — 注入 14 条 messages（6 条用户输入），模型正确回忆「蓝鲸」 |
| A05 | 插话中断 / 保留 / 无过期块 | PASS — 第 4 个真实块后插话，保留 15 字、DB `interrupted`、取消确认后 2s 内 0 个过期块 |
| A06 | 打断位置 + 新输入续答 | PASS — 新回复 3 字 / 2 块，上下文含打断标记，DB 最新状态 `complete` |
| A07 | 刷新 / 重连历史保留 | PASS — 恢复 17 条消息，id 顺序一致，含 `interrupted` 标记 |

**同期真实浏览器复核**：Playwright + Edge headless 打开真实服务，绿色「API · glm-4.7」徽章，
发送「用一句话说明什么是实时流式 AI」后收到真实逐块回复（42 块 · 5.0s），
状态栏「回复完成」、错误 toast 未出现、console error=0。

### 达成 8/8 之前真实发生并修复的 4 个问题（未隐瞒）

| 轮次 | 真实结果 | 根因与修复 |
|------|----------|------------|
| 第 1 次 | ERROR 中断（A00 FAIL / A02 被 `AI_AUTH_FAILED`） | 首个 Key 上游 401 失效；用户换发有效 Key |
| 第 2 次 | 4/8 | 400/1214「messages 参数非法」：`greeting`/`idle` 只有 system 消息 → `build_messages()` 补协议级 user 触发消息；`build_context_check` 缺项目根 `sys.path`；A05 断言把「插话发出→服务端确认取消」之间的在途正常块误判为过期块 → 改为以 `ai:interrupted` 帧为分界线 |
| 第 3 次 | 7/8 | 插话取消后连续 9 次 `Connection error.`：Windows 系统代理在强关 SSE 后短暂拒连 → 上游客户端默认直连（`AI_TRUST_ENV_PROXY=false`），并加 `AI_STREAM_RETRIES=3` 仅在未产出内容前重试 |
| **第 4 次（最终）** | **8/8** | 上述修复后一次完整通过 |

> 分层复核：`smoke_test.py` 13/13（MOCK 回归）、`error_injection_test.py` 7/7（本地假上游），
> 与本节 8/8（真实智谱 API）互不混称。

---

## 8. 并发与会话归属专项验收（2026-12-14，答辩反馈整改）

答辩反馈指出「并发控制不合理、有的地方用一把锁有的用两把锁、线程可能出问题、
前端有可能画的是一个会话但显示另一个会话的内容」。核查**属实**，整改与验证见
`docs/CONCURRENCY.md`，本节只记录真实执行结果（机器可读：`docs/concurrency_test_results.json`）。

| 编号 | 场景 | 真实结果 |
|------|------|----------|
| P01 | 3 连接 / 6 条并发插话 | PASS — 用户消息 6/6 落库；AI 消息 7 条中仅 1 条 `complete`、0 条 `streaming`、0 个中断后过期块、0 个 `INTERNAL_ERROR` |
| P02 | A/B 双会话并行流式 | PASS — B 收到 49 个会话帧，0 个来自 A；全部帧 `session_id` 正确；DB 内容互不混串 |
| P03 | 生成中 A→B 快速切换 | PASS — 服务端确认切换后 25 个会话帧全属于 B、0 个 A 泄漏；切回 A 恢复 3 条正确消息 |
| P04 | 生成中删除会话 | PASS — 级联删除干净、0 个残留帧、无 streaming 僵尸行，之后新会话仍可正常生成 |
| P05 | 同会话 2 连接广播 | PASS — 收到完全相同的 39 个增量块，顺序与 `message_id` 一致 |
| P06 | Playwright + Edge 浏览器串台 | PASS — A 生成中切到 B，B 的 DOM 无 A 文本 / 无重复气泡 id、console error=0 |

**汇总 6/6 通过（0 跳过、0 失败）**。CI 无 Playwright/Edge，P06 明确记为 `SKIPPED`
并写入结果文件的 `browser_layer` 字段，不冒充已测；其余 5 项每次 push 都跑。

### 整改过程中真实发生并修复的失败轮次（未删改）

| 轮次 | 结果 | 根因与修复 |
|------|------|------------|
| 第 1 次 | 4/6（P03、P04 FAIL） | `broadcast()` 只在取目标快照时校验一次绑定，切换/删除后已入队的旧帧继续发出 → 增加**逐连接二次绑定校验**；同时修正测试断言：以服务端确认帧（`history` / 删除后 `session:list`）为分界，而不是客户端发出命令的时刻，避免把正常在途帧误判为缺陷 |
| 第 2 次 | 5/6（P03 FAIL） | 测试脚本 `Client.wait()` 未传 `min_seq`，命中了此前创建 B 时的旧 `history`，导致分界线取错 → 限定 `min_seq` |
| **第 3 次** | **6/6** | 上述修复后完整通过 |

另修一处同类一致性缺陷：`/api/models` 原先使用默认代理客户端，而流式生成使用直连客户端，
导致 A00 偶发 `AI_CONNECTION_FAILED`。统一为 `AIService._new_client()` 并对瞬时故障做有界重试后，
`/api/models` 真实返回 13 个模型、`available=true`，`api_test.py` 复跑 **8/8**。

> 分层复核：代码检查通过、`smoke_test.py` 13/13、`error_injection_test.py` 7/7、
> `concurrency_test.py` 6/6、`api_test.py` 8/8（真实智谱）、真实模式浏览器复核
> （33 块真实流式、状态「回复完成」、console 0 错误），五层互不混称。

---

## 9. 空闲主动询问复述缺陷专项回归（2026-12-14，真实截图反馈）

用户截图显示「同一段话重复两个气泡」。查 `data/chat.db` 确认是**两条独立 AI 消息**：
`id=388 trigger=user chunks=87` 与 `id=389 trigger=idle chunks=87`，
内容一字不差；另有 `385/386` 一组几乎相同的问候复述。因此排除前端重复渲染，
也排除 `awaiting_user_reply` 闩锁失效（两次 idle 都在用户发言之后，是合法的新一轮沉默）。

**根因**：`build_messages()` 仅在历史无 `user` 消息时补协议级触发消息；
idle 时请求以「上一条 assistant 完整回复」结尾，模型续写复述了它。

新增 `scripts/idle_dedup_test.py`，`python scripts/idle_dedup_test.py --live` 真实执行结果
（机器可读：`docs/idle_dedup_results.json`）：

| 编号 | 层 | 验收项 | 真实结果 |
|------|----|--------|----------|
| S1 | 离线结构 | idle 末尾追加禁止复述的协议级 user 消息 | PASS — `roles=[system,user,assistant,user]` |
| S2 | 离线结构 | greeting 末尾追加协议级 user 消息 | PASS |
| S3 | 离线结构 | `trigger=user` 历史结构保持不变 | PASS — 不注入协议级消息 |
| L1 | 真实服务 | 用户回复定稿 → 静默触发 idle → 不复述 | PASS — 113 字回复 / 28 字询问，相似度 **0.014**，`elapsed=43s` |

**汇总 4/4 通过，0 失败**。另一次独立真实探针：108 字回复 / 20 字询问，
相似度 **0.031**（修复前截图为 ≈1.0）。两次 idle 询问分别是
「嗨，还在吗？是不是已经开始动手做夜宵啦？」与
「怎么没动静啦？是去厨房准备大显身手了，还是想聊点别的呀？」—— 贴合语境但均不复述。

CI 无密钥、不等待长空闲周期，只跑 S1~S3；L1 在真实服务本机执行并单独记录，不混称。

> 修后全量复核：代码检查通过、`smoke_test.py` 13/13、`error_injection_test.py` 7/7、
> `concurrency_test.py` 6/6、`idle_dedup_test.py` 4/4、`api_test.py` 8/8（真实智谱），
> 六层互不混称。

### 隔夜真实使用复核（2026-12-15，非脚本构造）

修复部署后页面持续挂着，用户真实输入过「你好」与
「一般agent开发前后端用的是什么基本架构？」，服务在 `mode=api` 下自然触发了
3 次 `trigger=idle` 主动询问。逐条比对相邻 AI 消息文本：

| idle 消息 | 上一条 AI 消息类型 | 相似度 | idle 询问内容 |
|-----------|------------------|--------|--------------|
| `id=421` | greeting（45 块） | 0.124 | 「嘿，还在吗？是不是刚才那个话题不太感兴趣？…」 |
| `id=424` | user 回复（37 块） | 0.145 | 「哈喽？还在不在线呀，是不是跑去忙别的了？」 |
| `id=427` | user 回复（67 块，技术选型长答案） | 0.066 | 「咋不说话了，是在琢磨技术选型还是被需求卡住了？」 |

3 次均远低于 0.6 阈值，且询问贴合语境、不复述长答案。该数据来自真实页面使用，
**不是测试脚本构造**，补强了 L1 一次性探针的结论。
