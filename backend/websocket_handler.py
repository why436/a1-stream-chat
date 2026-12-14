"""websocket_handler.py — 实时通信与任务调度核心（本项目最难、最值得讲解的模块）

职责：
1. 维护 WebSocket 连接与 session_id 的绑定/分组广播。
2. 解析 JSON 协议帧并分发（会话列表 / 创建 / 切换 / 消息 / 心跳）。
3. 用 asyncio.Task 表示「一次 AI 生成」，按 session_id 互斥。
4. **插话取消**：收到新的 message:send 时 task.cancel()，由取消发起者把
   已生成部分定稿为 status='interrupted' 并广播，再启动新任务。
5. idle_watcher 后台协程：用户沉默超时后 AI 主动发起询问。

为什么「中断收尾」放在取消方而不是被取消的任务里？
    被 cancel 的任务内部再执行 await 有被二次取消的风险；由发起方在
    `await task` 完成后统一做数据库定稿与广播，逻辑更稳、更容易解释，
    也能保证「旧任务收尾完成」之后才启动新任务，避免并发写同一条消息。
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import dataclass, field
from typing import Any

from fastapi import WebSocket, WebSocketDisconnect

from .ai_service import AIService, AIServiceError, ReplyContext, safe_text
from .database import Database, now_iso

log = logging.getLogger("alchemyst.ws")


@dataclass
class GenerationState:
    """一次生成的运行态。chunks 同时用于「打断后保留已生成部分」与统计。"""

    message_id: int
    trigger: str  # user | greeting | idle
    chunks: list[str] = field(default_factory=list)
    # 插话时由取消方立刻置位。即使 SDK 流内部还有缓冲块，旧任务也会在
    # 下一次迭代开头自行退出，绝不继续落库 / 广播（避免消息混乱）。
    cancelled: bool = False


@dataclass
class SessionRuntime:
    """每个会话独立的一组运行状态，互不干扰。"""

    connections: set[WebSocket] = field(default_factory=set)
    task: asyncio.Task | None = None
    state: GenerationState | None = None
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    last_activity: float = field(default_factory=time.monotonic)
    last_proactive: float = 0.0
    # 需求 7 的「一轮沉默只问一次」闩锁：AI 主动询问后保持置位，
    # 直到用户真正发言才复位，避免页面长期挂着时反复刷出重复的自动消息。
    awaiting_user_reply: bool = False


class ConnectionManager:
    def __init__(
        self,
        db: Database,
        ai: AIService,
        idle_timeout: float = 30.0,
        max_message_length: int = 2000,
    ) -> None:
        self.db = db
        self.ai = ai
        self.idle_timeout = max(1.0, idle_timeout)
        self.max_message_length = max_message_length
        self.runtimes: dict[str, SessionRuntime] = {}
        self._watcher: asyncio.Task | None = None

    def runtime(self, session_id: str) -> SessionRuntime:
        if session_id not in self.runtimes:
            self.runtimes[session_id] = SessionRuntime()
        return self.runtimes[session_id]

    async def start(self) -> None:
        self._watcher = asyncio.create_task(self.idle_watcher(), name="idle-watcher")
        log.info("空闲监控已启动，超时阈值 %s 秒", self.idle_timeout)

    async def stop(self) -> None:
        if self._watcher and not self._watcher.done():
            self._watcher.cancel()
            try:
                await self._watcher
            except asyncio.CancelledError:
                pass
        for rt in self.runtimes.values():
            if rt.task and not rt.task.done():
                rt.task.cancel()
        log.info("WebSocket 管理器已停止")

    # ---------------- 发送与广播 ----------------

    @staticmethod
    async def _send(ws: WebSocket, frame: dict[str, Any]) -> bool:
        try:
            await ws.send_json(frame)
            return True
        except Exception:
            return False

    async def _error(self, ws: WebSocket, code: str, message: str) -> None:
        await self._send(ws, {"type": "error", "data": {"code": code, "message": message}})

    async def broadcast(self, session_id: str, frame: dict[str, Any]) -> None:
        """向同一会话的所有连接广播；单连接失败不影响其他连接。"""
        rt = self.runtime(session_id)
        dead: list[WebSocket] = []
        for ws in list(rt.connections):
            if not await self._send(ws, frame):
                dead.append(ws)
        for ws in dead:
            rt.connections.discard(ws)

    async def broadcast_all(self, frame: dict[str, Any]) -> None:
        for session_id in list(self.runtimes):
            await self.broadcast(session_id, frame)

    @staticmethod
    def _status(session_id: str, message_id: int, status: str) -> dict[str, Any]:
        return {
            "type": "ai:status",
            "data": {"session_id": session_id, "message_id": message_id, "status": status},
        }

    # ---------------- 连接生命周期 ----------------

    async def handle(self, ws: WebSocket) -> None:
        await ws.accept()
        hello = dict(self.ai.describe())
        hello.update({"idle_timeout": self.idle_timeout, "server_time": now_iso()})
        await self._send(ws, {"type": "hello", "data": hello})
        # 每个连接独立记录当前绑定的会话（切换时从旧会话解除绑定）
        conn_state: dict[str, str | None] = {"session_id": None}

        try:
            while True:
                # 用 receive() 而非 receive_text()：同时兼容文本帧、二进制帧与断开帧，
                # 避免客户端误发 binary 时抛 KeyError 直接打断整条连接。
                message = await ws.receive()
                if message["type"] == "websocket.disconnect":
                    break
                raw = message.get("text")
                if raw is None:
                    payload = message.get("bytes")
                    if payload is None:
                        continue
                    try:
                        raw = payload.decode("utf-8")
                    except UnicodeDecodeError:
                        await self._error(ws, "BAD_FRAME", "二进制帧不是合法 UTF-8")
                        continue
                try:
                    frame = json.loads(raw)
                except json.JSONDecodeError:
                    await self._error(ws, "BAD_FRAME", "无法解析 JSON 帧")
                    continue
                if not isinstance(frame, dict):
                    await self._error(ws, "BAD_FRAME", "帧必须是 JSON 对象")
                    continue
                try:
                    await self._dispatch(ws, frame, conn_state)
                except Exception as exc:  # 单个坏帧不能打死整条连接
                    log.exception("处理帧失败: %s", frame.get("type"))
                    await self._error(ws, "INTERNAL_ERROR", f"服务端处理异常：{exc}")
        except WebSocketDisconnect:
            pass
        except Exception:
            log.exception("WebSocket 连接异常终止")
        finally:
            sid = conn_state["session_id"]
            if sid:
                self.runtime(sid).connections.discard(ws)
                log.info("连接断开，已从会话 %s 移除（生成任务不受影响）", sid[:8])

    async def _dispatch(
        self, ws: WebSocket, frame: dict[str, Any], conn_state: dict[str, str | None]
    ) -> None:
        typ = frame.get("type")
        if typ == "ping":
            await self._send(ws, {"type": "pong", "data": {"server_time": now_iso()}})
        elif typ == "session:list":
            await self._send(
                ws, {"type": "session:list", "data": {"sessions": await self.db.list_sessions()}}
            )
        elif typ == "session:create":
            await self._on_session_create(ws, frame)
        elif typ == "session:switch":
            await self._on_session_switch(ws, frame, conn_state)
        elif typ == "message:send":
            await self._on_message_send(ws, frame, conn_state)
        elif typ == "session:rename":
            await self._on_session_rename(ws, frame)
        elif typ == "session:delete":
            await self._on_session_delete(ws, frame)
        else:
            await self._error(ws, "UNKNOWN_TYPE", f"未知帧类型：{typ}")

    # ---------------- 会话操作 ----------------

    async def _on_session_create(self, ws: WebSocket, frame: dict[str, Any]) -> None:
        title = str(frame.get("title") or "").strip()
        if not title:
            title = f"新对话 {len(await self.db.list_sessions()) + 1}"
        session = await self.db.create_session(title[:40])
        await self._send(ws, {"type": "session:created", "data": {"session": session}})
        await self.broadcast_all(
            {"type": "session:list", "data": {"sessions": await self.db.list_sessions()}}
        )

    async def _on_session_switch(
        self, ws: WebSocket, frame: dict[str, Any], conn_state: dict[str, str | None]
    ) -> None:
        sid = str(frame.get("session_id") or "")
        if not sid:
            await self._error(ws, "MISSING_FIELD", "缺少 session_id")
            return
        if not await self.db.get_session(sid):
            await self._error(ws, "SESSION_NOT_FOUND", "会话不存在")
            return

        old = conn_state["session_id"]
        if old and old != sid:
            self.runtime(old).connections.discard(ws)
        rt = self.runtime(sid)
        rt.connections.add(ws)
        conn_state["session_id"] = sid

        messages = await self.db.get_messages(sid)
        await self._send(
            ws,
            {
                "type": "history",
                "data": {
                    "session_id": sid,
                    "messages": messages,
                    # 把「本轮是否已主动询问」同步给前端，避免界面继续显示
                    # 「即将主动开口」的倒计时，而服务端因闩锁不会再发问。
                    "awaiting_user_reply": rt.awaiting_user_reply,
                },
            },
        )
        rt.last_activity = time.monotonic()
        await self._ensure_greeting(sid)

    async def _ensure_greeting(self, session_id: str) -> None:
        """需求 1：空会话由 AI 主动发起第一轮对话。"""
        if await self.db.count_messages(session_id) == 0:
            await self.start_generation(session_id, trigger="greeting")

    async def _on_session_rename(self, ws: WebSocket, frame: dict[str, Any]) -> None:
        sid = str(frame.get("session_id") or "")
        title = str(frame.get("title") or "").strip()[:40]
        if not sid or not title:
            await self._error(ws, "MISSING_FIELD", "缺少 session_id 或 title")
            return
        if not await self.db.get_session(sid):
            await self._error(ws, "SESSION_NOT_FOUND", "会话不存在")
            return
        await self.db.rename_session(sid, title)
        await self.broadcast_all(
            {"type": "session:list", "data": {"sessions": await self.db.list_sessions()}}
        )

    async def _on_session_delete(self, ws: WebSocket, frame: dict[str, Any]) -> None:
        sid = str(frame.get("session_id") or "")
        if not sid:
            await self._error(ws, "MISSING_FIELD", "缺少 session_id")
            return
        await self._cancel_active(sid)
        ok = await self.db.delete_session(sid)
        if not ok:
            await self._error(ws, "SESSION_NOT_FOUND", "会话不存在")
            return
        # 先广播再移除 runtime：保证发起删除的这个连接也能收到最新列表
        await self.broadcast_all(
            {"type": "session:list", "data": {"sessions": await self.db.list_sessions()}}
        )
        self.runtimes.pop(sid, None)

    # ---------------- 用户消息 / 插话 ----------------

    async def _on_message_send(
        self, ws: WebSocket, frame: dict[str, Any], conn_state: dict[str, str | None]
    ) -> None:
        sid = str(frame.get("session_id") or conn_state["session_id"] or "")
        raw_content = frame.get("content")
        content = "" if raw_content is None else str(raw_content)

        # 空消息 / 纯空白 / 超长：统一走 error 通道，不污染历史
        if not content.strip():
            await self._error(ws, "EMPTY_MESSAGE", "消息不能为空")
            return
        if len(content) > self.max_message_length:
            await self._error(
                ws, "MESSAGE_TOO_LONG", f"消息不能超过 {self.max_message_length} 字符"
            )
            return
        content = content.strip()
        session = await self.db.get_session(sid)
        if not session:
            await self._error(ws, "SESSION_NOT_FOUND", "会话不存在，请先创建或切换会话")
            return

        # 1. 用户消息先落库并广播（顺序上位于被打断的 AI 消息之后）
        user_msg = await self.db.add_message(sid, "user", content, "complete")
        await self.broadcast(sid, {"type": "message:user", "data": {"message": user_msg}})

        # 2. 首条消息自动生成会话标题
        if session["title"].startswith("新对话"):
            await self.db.rename_session(sid, content[:18] + ("…" if len(content) > 18 else ""))

        # 3. 插话取消：返回被取消回复已生成的部分（可能为空串）
        partial = await self._cancel_active(sid)

        rt = self.runtime(sid)
        rt.last_activity = time.monotonic()
        # 用户真正发言了 → 解除「已主动询问」闩锁，下一轮沉默可再问一次
        rt.awaiting_user_reply = False

        # 4. 重建上下文：历史（含被标记 interrupted 的回复）+ 打断位置 + 新输入
        history = await self.db.get_recent_messages(sid, self.ai.context_limit)
        ctx = ReplyContext(
            history=history,
            trigger="user",
            user_text=content,
            interrupted_content=partial,
        )
        await self.start_generation(sid, trigger="user", ctx=ctx)
        await self.broadcast_all(
            {"type": "session:list", "data": {"sessions": await self.db.list_sessions()}}
        )

    # ---------------- 生成任务的启动 / 取消 / 收尾 ----------------

    async def start_generation(
        self, session_id: str, trigger: str, ctx: ReplyContext | None = None
    ) -> int | None:
        """为会话启动一次流式生成；同一会话同时只允许一个任务（lock + task 双重保证）。"""
        rt = self.runtime(session_id)
        async with rt.lock:
            if rt.task is not None and not rt.task.done():
                return None
            placeholder = await self.db.add_message(
                session_id, "ai", "", "streaming", {"trigger": trigger}
            )
            if ctx is None:
                ctx = ReplyContext(
                    history=await self.db.get_recent_messages(
                        session_id, self.ai.context_limit
                    ),
                    trigger=trigger,
                )
            state = GenerationState(message_id=placeholder["id"], trigger=trigger)
            rt.state = state
            task = asyncio.create_task(
                self._generate(session_id, state, ctx),
                name=f"gen-{session_id[:8]}-{placeholder['id']}",
            )
            rt.task = task
            task.add_done_callback(lambda t, s=session_id: self._on_task_done(s, t))
            return placeholder["id"]

    async def _generate(
        self, session_id: str, state: GenerationState, ctx: ReplyContext
    ) -> None:
        mid = state.message_id
        started = time.monotonic()
        try:
            await self.broadcast(session_id, self._status(session_id, mid, "thinking"))
            if state.trigger != "user":
                await self.broadcast(
                    session_id,
                    {
                        "type": "ai:proactive",
                        "data": {
                            "session_id": session_id,
                            "message_id": mid,
                            "trigger": state.trigger,
                        },
                    },
                )

            streaming_announced = False
            current = asyncio.current_task()
            async for delta in self.ai.stream_reply(ctx):
                # 插话守卫：旧任务被取消后，SDK 流内部可能还有缓冲块。
                # 一旦检测到取消标志（或已被新任务替换）立即按取消退出，
                # 保证过期内容绝不落库、绝不广播。
                if state.cancelled or self.runtime(session_id).task is not current:
                    raise asyncio.CancelledError()
                if not streaming_announced:
                    await self.broadcast(session_id, self._status(session_id, mid, "streaming"))
                    streaming_announced = True
                state.chunks.append(delta)
                await self.db.append_message_content(mid, delta)  # 每块都落库
                await self.broadcast(
                    session_id,
                    {
                        "type": "ai:chunk",
                        "data": {
                            "session_id": session_id,
                            "message_id": mid,
                            "delta": delta,
                        },
                    },
                )

            await self.db.finalize_message(
                mid, "complete", {"trigger": state.trigger, "chunks": len(state.chunks)}
            )
            await self.broadcast(
                session_id,
                {
                    "type": "ai:done",
                    "data": {
                        "session_id": session_id,
                        "message_id": mid,
                        "content": "".join(state.chunks),
                        # v2：把流式证据下发给前端展示，便于答辩时直观看到「逐块生成」
                        "chunks": len(state.chunks),
                        "elapsed_ms": int((time.monotonic() - started) * 1000),
                    },
                },
            )
            await self.broadcast(session_id, self._status(session_id, mid, "done"))
        except asyncio.CancelledError:
            # 不在已取消的任务里做 await；定稿与广播由 _cancel_active 完成
            raise
        except AIServiceError as exc:
            # 上游错误已由 ai_service 分类并脱敏，原样传给前端
            await self._fail_generation(session_id, state, exc)
        except Exception as exc:
            # 不用 log.exception：traceback 可能夹带上游请求信息；
            # 只记录类型与脱敏后的消息。
            log.error("生成任务异常 %s: %s", type(exc).__name__, safe_text(str(exc)))
            await self._fail_generation(
                session_id,
                state,
                AIServiceError(
                    f"生成异常：{safe_text(str(exc))}",
                    "AI_INTERNAL_ERROR",
                    "请查看服务端日志后重试。",
                ),
            )
        finally:
            # AI 说完（或被中断）后重新计时，空闲判定从这一刻开始
            self.runtime(session_id).last_activity = time.monotonic()

    async def _fail_generation(
        self, session_id: str, state: GenerationState, error: AIServiceError
    ) -> None:
        """上游失败时明确保留已生成部分并报结构化错误，绝不伪造成功回复。

        error.code 区分 401 / 余额不足 / 限流 / 超时 / 5xx 等，前端据此显示
        明确中文提示与可执行的修复建议；消息已脱敏，不含密钥。
        """
        partial = "".join(state.chunks)
        reason = safe_text(str(error))
        await self.db.finalize_message(
            state.message_id,
            "interrupted",
            {
                "trigger": state.trigger,
                "interrupted_at": len(partial),
                "error_code": error.code,
                "error": reason[:200],
            },
        )
        await self.broadcast(
            session_id,
            {
                "type": "ai:interrupted",
                "data": {
                    "session_id": session_id,
                    "message_id": state.message_id,
                    "content": partial,
                },
            },
        )
        await self.broadcast(
            session_id, self._status(session_id, state.message_id, "interrupted")
        )
        await self.broadcast(
            session_id,
            {
                "type": "error",
                "data": {
                    "code": error.code,
                    "message": reason,
                    "hint": error.hint,
                    "partial_saved": bool(partial),
                    "provider": self.ai.provider,
                    "message_id": state.message_id,
                },
            },
        )
        log.warning(
            "会话 %s 生成失败 [%s]：%s", session_id[:8], error.code, reason
        )

    async def _cancel_active(self, session_id: str) -> str:
        """取消当前生成任务，把已生成部分落库为 interrupted，并返回该片段。

        返回的字符串会作为「被打断位置」注入下一轮上下文。
        """
        rt = self.runtime(session_id)
        task = rt.task
        # 关键：必须先捕获 state 引用。Task 的 done_callback 会先于
        # `await task` 的唤醒被调度，它可能已经把 rt.state 置为 None；
        # 若在这里才读 rt.state，就会丢失已生成片段，中断保留功能失效。
        state = rt.state
        if task is None or task.done():
            rt.task = None
            rt.state = None
            return ""

        # 先打标志再 cancel：旧任务在 SDK 流缓冲中醒来时，会先命中守卫退出，
        # 不会把已过期的内容继续写进消息或推给前端。
        if state is not None:
            state.cancelled = True
        task.cancel()
        try:
            await task  # 等待取消点抛出 CancelledError、任务彻底结束
        except asyncio.CancelledError:
            pass
        except Exception:
            log.exception("被取消的任务抛出非预期异常")

        partial = "".join(state.chunks) if state else ""
        rt.task = None
        rt.state = None

        if state is not None:
            await self.db.finalize_message(
                state.message_id,
                "interrupted",
                {
                    "trigger": state.trigger,
                    "interrupted_at": len(partial),
                    "reason": "user_interrupt",
                },
            )
            await self.broadcast(
                session_id,
                {
                    "type": "ai:interrupted",
                    "data": {
                        "session_id": session_id,
                        "message_id": state.message_id,
                        "content": partial,
                    },
                },
            )
            await self.broadcast(
                session_id, self._status(session_id, state.message_id, "interrupted")
            )
            log.info(
                "会话 %s 的回复被打断，已保留 %s 个字符", session_id[:8], len(partial)
            )
        return partial

    def _on_task_done(self, session_id: str, task: asyncio.Task) -> None:
        """任务结束回调：清理注册表并检索异常，避免 'exception never retrieved' 告警。

        用 `rt.task is task` 判断，防止「旧任务的回调」误清新启动的任务。
        """
        rt = self.runtime(session_id)
        if rt.task is task:
            rt.task = None
            rt.state = None
        if task.cancelled():
            return
        exc = task.exception()
        if exc:
            log.error("生成任务 %s 异常结束: %s", task.get_name(), exc)

    # ---------------- 空闲主动询问 ----------------

    async def idle_watcher(self) -> None:
        """需求 7：每秒扫描一次，用户沉默超时后 AI 主动询问。

        一轮沉默只询问一次：询问发出后 awaiting_user_reply 置位，
        之后无论沉默多久都不再重复落库，直到用户再次发言解除闩锁。
        这样既满足「主动发起」，又不会把聊天记录刷成满屏重复话术。
        """
        try:
            while True:
                await asyncio.sleep(1.0)
                now = time.monotonic()
                for sid, rt in list(self.runtimes.items()):
                    if not rt.connections:
                        continue
                    if rt.awaiting_user_reply:
                        continue  # 已问过，等用户开口再解锁
                    if rt.task is not None and not rt.task.done():
                        continue
                    if now - rt.last_activity < self.idle_timeout:
                        continue
                    if await self.db.count_messages(sid) == 0:
                        continue  # 空会话交给 greeting
                    rt.last_proactive = now
                    rt.awaiting_user_reply = True
                    await self.start_generation(sid, trigger="idle")
                    log.info("会话 %s 长时间无输入，AI 主动询问（本轮仅一次）", sid[:8])
        except asyncio.CancelledError:
            pass
