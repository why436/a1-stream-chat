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

- **真实大模型 API 链路未实测**：本机没有 `ALCHEMYST_API_KEY`，因此 `ai_service._api_stream()` 的
  SSE 解析路径只做了代码级实现与语法检查，**没有向任何真实服务商发起过请求**。
  本项目没有伪造任何 API 调用或返回值；所有演示与测试均在明确标注的 MOCK 模式下完成。
  配置密钥后的验证方法见 README「切换到真实 API」。
- **C12 是静态源码检查**，不是浏览器渲染截图验证。深色模式 / 布局 / 动效建议在浏览器中手工确认
  （README 提供手工验收清单）。
- **多标签页广播、超长会话、并发压力**未做专项压测；架构上按 `session_id` 互斥，定位为单机教学演示系统。
- 测试使用隔离库 `data/test_chat.db`，演示库 `data/chat.db` 的界面数据需人工在浏览器中使用，不在自动化断言范围内。
