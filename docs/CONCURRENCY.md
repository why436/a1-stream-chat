# 并发控制与会话归属说明（v2.7）

> 本文回应答辩反馈：「并发控制不合理、有的地方用一把锁有的用两把锁、线程可能出问题、
> 前端有可能画的是一个会话但显示另一个会话的内容」。
> 结论：**反馈属实**，已做架构级重构而非打补丁，并用真实压力测试证明。

## 1. 反馈对应的真实缺陷（修复前）

| # | 缺陷 | 触发场景 | 后果 |
|---|------|----------|------|
| D1 | 只有 `start_generation()` 取 `rt.lock`；`_cancel_active()`、done-callback、`idle_watcher`、`_on_session_delete` 直接裸写 `rt.task` / `rt.state` | 两个连接同时插话；idle 与用户消息撞在同一秒 | 锁形同虚设，状态所有权不清，可能双任务或丢片段 |
| D2 | 「取消旧任务 → 启动新任务」跨多个 `await`，不在同一临界区 | 多连接连续插话 | 后一条消息落库但 `_start_locked` 被前一个任务挡住 → **用户消息无回复** |
| D3 | `conn_state`（每连接）与 `rt.connections`（每会话）是两份独立状态 | 切换会话 | 解绑不同步，旧会话帧继续广播到已切走的连接 |
| D4 | 除 `history` 外，前端所有帧都不校验 `session_id` | A 会话生成中切到 B | A 的 `ai:chunk` / `ai:status` 被画进 B 的界面 —— **反馈指出的串台** |
| D5 | `message:user` 等帧不带 `session_id` | 同上 | 前端即使想校验也无依据 |
| D6 | 删除会话时 `runtimes.pop()` 无墓碑标记 | 生成中删除会话 | 在途任务用 `runtime()` 复活 runtime，继续广播已删会话 |
| D7 | `/api/models` 用默认代理客户端，流式生成用直连客户端 | 本机 `HTTPS_PROXY` 抖动 | 同一凭据下 A00 偶发 `Connection error.`，策略不一致 |

## 2. 重构后的并发模型

### 2.1 共享状态清单（全部有明确所有者）

| 状态 | 所有者 | 保护方式 |
|------|--------|----------|
| `runtimes` 字典、`_bindings` 连接绑定表 | `ConnectionManager` | L2 `_registry_lock` |
| `rt.task` / `rt.state` / `rt.awaiting_user_reply` / `rt.deleted` / `rt.last_activity` | `SessionRuntime` | L1 `rt.lock`（写） |
| `rt.connections` | L2 `_registry_lock` | 只由 `_bind` / `_unbind` 修改 |
| `GenerationState.chunks` / `.cancelled` | 单个生成任务 + 取消方 | 单事件循环内无 await 交错；`cancelled` 作协作式守卫 |
| SQLite | 单 `aiosqlite.Connection` | 连接内工作线程串行执行 SQL；追加用 `content = content \|\| ?` 原子 SQL |

### 2.2 只有两把锁，且锁序固定

```mermaid
flowchart TD
    A["会话命令 L1: rt.lock<br/>串行化 切换/删除/消息/主动发起/空闲询问"] -->|"合法：L1 → L2"| B["注册表 L2: _registry_lock<br/>短临界区，仅字典/set 操作"]
    B -.->|"禁止：不得在持 L2 时取 L1"| A
    C["_generate 后台任务<br/>从不取锁"] -->|"只读守卫"| D["state.cancelled<br/>rt.task is current_task"]
    E["同步 done-callback<br/>identity CAS，无 await"] -->|"唯一免锁路径"| F["rt.task is task 才清空"]
```

- **唯一合法嵌套顺序：`L1 → L2`**。L2 内不取 L1，因此不存在 AB-BA 死锁。
- L1 串行化一个会话的**整条命令**：`_on_message_send` 把「用户消息落库 → 取消旧任务 →
  定稿 broadcast → 启动新任务」放在**同一个 `async with rt.lock`**，D2 被消除。
- L2 只做纯字典/set 操作（无业务 `await`），持有时间极短。
- `_generate()` 是后台任务，**从不取任何锁**：只用 `state.cancelled` 与
  `rt.task is current_task` 做守卫，收尾交给命令方。因此 L1 内 `await task` 不会死锁。
- 唯一免锁写入是同步 done-callback 的 identity CAS（`rt.task is task` 才清空），
  它在事件循环里无 `await`、原子执行，不新建 Task，不是第三条并发路径。
- `_cancel_active_locked()` 在 L1 内**先把 `rt.task` / `rt.state` 置 `None` 再 `cancel()`**，
  使回调的 CAS 落空，既不丢已生成片段，也不会误清稍后新启动的任务。

### 2.3 为什么不是 Python 线程锁

服务端是**单进程 + 单 asyncio 事件循环**：所有 WebSocket handler、生成任务、watcher
都在同一个线程里协作式调度，不存在 `threading.Lock` 要保护的多线程数据竞争。
`aiosqlite` 内部有一个后台工作线程，但它只负责串行执行提交给该连接的 SQL 语句；
本项目用 `content = content || ?` 这类原子 SQL 追加，避免「读-改-写」跨连接交错。
`ThreadingHTTPServer` 只出现在 `scripts/error_injection_test.py` 的**本地假上游**里，
属于测试夹具，不是业务服务的并发模型。

## 3. 帧归属双保险（解决「画 A 显示 B」）

1. **服务端**：`_bindings` 是连接→会话的唯一真相源（删掉了 `conn_state`，消除 D3）。
   `broadcast()` 先按「此刻仍绑定该会话」取目标快照，**发送前逐连接二次校验绑定**；
   所有会话帧统一补 `session_id`；全局帧 `session:list` 走 `broadcast_all()` 且不带
   `session_id`，不会被前端守卫误过滤。
2. **前端**：`handle(frame, ws)` 开头统一校验
   `ws === state.ws`（丢弃旧连接残留帧）与 `d.session_id === state.sessionId`
   （丢弃别的会话帧）；`switchSession()` 调 `resetViewState()` 清空气泡、生成中状态、
   失败态与主动询问闩锁，状态栏/发送按钮不会带着 A 的状态显示在 B 上。

网络层无法消除「切换命令到达服务端之前已在 TCP 队列里的在途帧」，因此第二道校验是必要的；
压力测试也以**服务端确认帧**（`history` / 删除后的 `session:list`）为分界判定泄漏，
避免把正常在途帧误判为缺陷，也避免把真缺陷放过去。

## 4. 各路径锁使用对照（评审可直接核查）

| 路径 | L1 `rt.lock` | L2 `_registry_lock` | 备注 |
|------|:---:|:---:|------|
| `_on_message_send`（落库→取消→启动） | ✅ 整段 | ✅ 经 broadcast / get_runtime | 原子命令区 |
| `_on_session_switch` | ✅ | ✅ 经 `_bind` | history 与绑定同临界区 |
| `_on_session_delete` | ✅ | ✅ 经 broadcast_all / 显式清理 | 墓碑 `deleted=True` |
| `start_generation` / `_start_locked` | ✅ | — | `_start_locked` 不再取锁 |
| `_cancel_active_locked` | ✅（由调用方持有） | ✅ 经 broadcast | 锁内 `await task` |
| `idle_watcher` | ✅ 双重检查 | ✅ 经 `_start_locked`→DB/广播 | 预检查只读快照 |
| `broadcast` / `broadcast_all` | — | ✅ | 逐连接二次绑定校验 |
| `_generate` | — | ✅ 经 broadcast | 从不取锁，只读守卫 |
| `_on_task_done` | — | — | 同步 CAS，无 await |

## 5. 专项验证（真实执行，非静态断言）

`python scripts/concurrency_test.py` 会真实拉起隔离服务（端口 8791、独立 DB、
明确标注的 MOCK 模式、`IDLE_TIMEOUT_SECONDS=120` 排除干扰），用多个真实 WebSocket
连接同时打帧，检查结果写 `docs/concurrency_test_results.json`。

| 编号 | 场景 | 断言 |
|------|------|------|
| P01 | 3 连接 / 6 条并发插话 | 用户消息 6/6 落库；仅 1 条 `complete`、0 条 `streaming`、0 个中断后过期块、0 个 `INTERNAL_ERROR` |
| P02 | A/B 双会话并行生成 | B 的 49 个会话帧 0 个来自 A；DB 内容互不混串；帧 `session_id` 全对 |
| P03 | 生成中 A→B 快速切换 | B 的 25 个后续帧 0 个 A 泄漏；切回 A 恢复正确历史 |
| P04 | 生成中删除会话 | 级联删除干净、0 个残留帧、无僵尸行、服务仍可新建会话 |
| P05 | 同会话 2 连接 | 收到完全相同的 39 个增量块，顺序与 message_id 一致 |
| P06 | Playwright + Edge 真实浏览器 | A 生成中切到 B，B 的 DOM 无 A 的文本/气泡、无重复 id、console 0 错误 |

**本机实测 6/6 通过（0 跳过）**。CI 环境无 Playwright/Edge，P06 明确记为 `SKIPPED`
并写入结果文件，不冒充已测；其余 5 项在 GitHub Actions 每次 push 都跑。

其余分层回归：`smoke_test.py` 13/13、`error_injection_test.py` 7/7、
`api_test.py` 8/8（真实智谱 glm-4.7）、真实模式浏览器复核（33 块真实流式、console 0 错误）。

## 6. 仍存在的边界

- 会话锁与注册表都是**进程内内存对象**：多 worker / 多机部署需要 Redis 等外部协调，
  已列入 `docs/ARCHITECTURE.md` §10 与 `docs/DEFENSE.md` 的局限，不假装已解决。
- `_bindings` 用 `WebSocket` 对象作键，依赖连接对象生命周期；断连 `finally` 中解绑，
  发送失败也按会话做条件解绑，不会误删新绑定。
- L1 内的 `await task` 依赖上游 SDK 在取消点及时响应；若上游读取卡死无取消点，
  由 `AI_REQUEST_TIMEOUT_SECONDS` 兜底（默认 60s）。
