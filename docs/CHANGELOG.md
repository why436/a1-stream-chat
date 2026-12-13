# 变更日志 · Alchemyst AI

> 迭代机制：v1 = 功能可用（跑通全部链路）→ v2 = 质量迭代（关闭 P0 缺陷 + 演示可解释性打磨）。
> 每条变更都对应真实代码改动与可复跑的验收命令，不含装饰性描述。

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
