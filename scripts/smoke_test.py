#!/usr/bin/env python3
"""scripts/smoke_test.py — Alchemyst AI 真实端到端验收脚本

本脚本**真的启动服务、真的建立 WebSocket 连接、真的读写 SQLite**，
不 mock 服务端、不伪造结果。每项断言的通过/失败与关键数据都会写入
docs/test_results.json，可直接作为考核演示的测试证据。

默认行为：自动拉起一个隔离的服务进程
    端口 8765 / 数据库 data/test_chat.db / IDLE_TIMEOUT_SECONDS=3 /
    ALCHEMYST_MOCK=true（无密钥，明确标注模拟模式）
跑完自动关闭进程，不污染 data/chat.db 中的演示数据。

用法：
    python scripts/smoke_test.py                       # 自启动隔离服务（推荐 / CI）
    python scripts/smoke_test.py --external --url http://127.0.0.1:8000
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Callable

import httpx
import websockets

# Windows 常配置系统代理（注册表 / getproxies()），会把 127.0.0.1 的 HTTP
# 请求也转发到代理并返回 502。本地回环探测必须 trust_env=False。
# 注意：ai_service 调用真实大模型 API 时保持默认（用户可能需要代理出网）。
ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))  # 允许直接 import backend.* 做代码级验证

TEST_DB = ROOT / "data" / "test_chat.db"
RESULTS_JSON = ROOT / "docs" / "test_results.json"


class Client:
    """轻量 WS 客户端：后台读帧 + 条件等待（按帧序号过滤，避免重复匹配旧帧）。"""

    def __init__(self, ws: Any) -> None:
        self.ws = ws
        self.frames: list[tuple[int, dict]] = []
        self._seq = 0
        self._wake: asyncio.Queue = asyncio.Queue()
        self._reader = asyncio.create_task(self._read())

    async def _read(self) -> None:
        try:
            async for raw in self.ws:
                try:
                    frame = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                self._seq += 1
                self.frames.append((self._seq, frame))
                self._wake.put_nowait(self._seq)
        except Exception:
            pass  # 连接关闭属正常路径

    def mark(self) -> int:
        return self._seq

    async def send(self, obj: dict) -> None:
        await self.ws.send(json.dumps(obj, ensure_ascii=False))

    async def send_raw(self, text: str) -> None:
        await self.ws.send(text)

    async def wait(
        self,
        pred: Callable[[dict], bool],
        timeout: float,
        desc: str,
        min_seq: int = 0,
    ) -> dict:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while True:
            for seq, frame in self.frames:
                if seq > min_seq and pred(frame):
                    return frame
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise AssertionError(f"等待超时（{timeout}s）：{desc}")
            try:
                await asyncio.wait_for(self._wake.get(), min(remaining, 0.4))
            except asyncio.TimeoutError:
                continue

    def chunks(self, message_id: int, min_seq: int = 0) -> list[str]:
        return [
            f["data"]["delta"]
            for seq, f in self.frames
            if seq > min_seq
            and f.get("type") == "ai:chunk"
            and (f.get("data") or {}).get("message_id") == message_id
        ]

    def statuses(self, min_seq: int = 0) -> list[str]:
        return [
            (f.get("data") or {}).get("status")
            for seq, f in self.frames
            if seq > min_seq and f.get("type") == "ai:status"
        ]

    async def wait_chunks(self, message_id: int, count: int, timeout: float = 6) -> int:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while True:
            n = len(self.chunks(message_id))
            if n >= count:
                return n
            if loop.time() > deadline:
                raise AssertionError(f"只收到 {n} 个 chunk，期望至少 {count} 个")
            await asyncio.sleep(0.02)

    async def close(self) -> None:
        try:
            await self.ws.close()
        except Exception:
            pass
        self._reader.cancel()
        try:
            await self._reader
        except (asyncio.CancelledError, Exception):
            pass


def query(sql: str, params: tuple = ()) -> list[sqlite3.Row]:
    conn = sqlite3.connect(str(TEST_DB))
    conn.row_factory = sqlite3.Row
    try:
        return conn.execute(sql, params).fetchall()
    finally:
        conn.close()


def http_url(base: str, path: str) -> str:
    return base.rstrip("/") + path


async def run_cases(base: str, idle_wait: float) -> list[dict]:
    results: list[dict] = []
    ws_base = base.replace("http://", "ws://").replace("https://", "wss://") + "/ws"

    async def case(cid: str, name: str, fn: Callable[[], Any]) -> None:
        try:
            detail = await fn()
            results.append({"id": cid, "name": name, "passed": True, "detail": str(detail)})
            print(f"[PASS] {cid} {name} -> {detail}", flush=True)
        except Exception as exc:  # noqa: BLE001
            results.append({"id": cid, "name": name, "passed": False, "detail": f"{type(exc).__name__}: {exc}"})
            print(f"[FAIL] {cid} {name} -> {type(exc).__name__}: {exc}", flush=True)

    shared: dict[str, Any] = {"client": None, "session_a": None, "session_b": None, "snapshot": []}

    # ---------- C01 静态资源与健康检查 ----------
    async def c01() -> str:
        async with httpx.AsyncClient(timeout=8, trust_env=False) as http:
            r = await http.get(http_url(base, "/"))
            assert r.status_code == 200 and "Alchemyst AI" in r.text, f"首页异常 {r.status_code}"
            css = await http.get(http_url(base, "/style.css"))
            js = await http.get(http_url(base, "/app.js"))
            assert css.status_code == 200 and js.status_code == 200, "静态资源不可访问"
            health = (await http.get(http_url(base, "/api/health"))).json()
        assert health["status"] == "ok", health
        assert health["mode"] == "mock", f"期望无密钥 MOCK 模式，实际 {health['mode']}"
        return f"首页/CSS/JS 均 200，/api/health mode={health['mode']}"

    await case("C01", "静态资源与健康检查", c01)

    # ---------- C02 建立 WS 与运行模式 ----------
    async def c02() -> str:
        ws = await websockets.connect(ws_base, open_timeout=8)
        c = Client(ws)
        shared["client"] = c
        hello = await c.wait(lambda f: f.get("type") == "hello", 8, "hello 帧")
        d = hello["data"]
        assert d["mode"] == "mock", d
        assert "未调用" in d["note"] or "模拟" in d["note"], "模拟模式必须明确标注"
        return f"hello: mode={d['mode']}, model={d['model']}, idle_timeout={d['idle_timeout']}s"

    await case("C02", "WebSocket 连接与 MOCK 模式标识", c02)

    c0: Client = shared["client"]
    if c0 is None:
        raise RuntimeError("C02 未建立连接，后续用例无法执行")

    # ---------- C03 AI 主动发起对话 ----------
    async def c03() -> str:
        mark = c0.mark()
        await c0.send({"type": "session:create", "title": "验收会话 A"})
        created = await c0.wait(lambda f: f.get("type") == "session:created", 8, "session:created", mark)
        sid = created["data"]["session"]["id"]
        shared["session_a"] = sid
        await c0.send({"type": "session:switch", "session_id": sid})
        history = await c0.wait(
            lambda f: f.get("type") == "history" and f["data"]["session_id"] == sid,
            8, "history", mark,
        )
        assert history["data"]["messages"] == [], "新会话历史应为空"
        proactive = await c0.wait(
            lambda f: f.get("type") == "ai:proactive" and f["data"]["trigger"] == "greeting",
            8, "AI 主动发起", mark,
        )
        mid = proactive["data"]["message_id"]
        done = await c0.wait(
            lambda f: f.get("type") == "ai:done" and f["data"]["message_id"] == mid,
            15, "greeting 完成", mark,
        )
        chunks = c0.chunks(mid, mark)
        assert len(chunks) >= 5, f"流式块过少：{len(chunks)}"
        assert "".join(chunks) == done["data"]["content"], "增量拼接与最终内容不一致"
        assert len(done["data"]["content"]) > 20, "AI 主动发起的问候内容过短"
        return f"空会话自动触发 greeting，{len(chunks)} 个增量块，共 {len(done['data']['content'])} 字"

    await case("C03", "AI 主动发起对话 + 流式输出", c03)

    # ---------- C04 用户消息 → 流式回复 + 状态序列 + 时间戳 ----------
    async def c04() -> str:
        mark = c0.mark()
        sid = shared["session_a"]
        await c0.send({"type": "message:send", "session_id": sid, "content": "请介绍一下 WebSocket 的原理"})
        user = await c0.wait(lambda f: f.get("type") == "message:user", 8, "用户消息回显", mark)
        m = user["data"]["message"]
        assert m["id"] > 0 and "T" in m["created_at"], "用户消息缺少 id 或时间戳"
        thinking = await c0.wait(
            lambda f: f.get("type") == "ai:status" and f["data"]["status"] == "thinking",
            8, "thinking 状态", mark,
        )
        mid = thinking["data"]["message_id"]
        await c0.wait_chunks(mid, 4)
        done = await c0.wait(
            lambda f: f.get("type") == "ai:done" and f["data"]["message_id"] == mid,
            15, "回复完成", mark,
        )
        chunks = c0.chunks(mid, mark)
        assert "".join(chunks) == done["data"]["content"], "chunk 累加与落库内容不一致"
        # ai:done 与 ai:status done 是两帧，必须显式等状态帧到达再断言序列
        await c0.wait(
            lambda f: f.get("type") == "ai:status" and f["data"]["status"] == "done",
            5, "done 状态", mark,
        )
        sts = c0.statuses(mark)
        assert "thinking" in sts and "streaming" in sts and "done" in sts, f"状态序列不完整：{sts}"
        row = query("SELECT status, content FROM messages WHERE id = ?", (mid,))[0]
        assert row["status"] == "complete", row["status"]
        shared["snapshot"] = list(c0.frames)
        return f"thinking→streaming→done 齐全，{len(chunks)} 块，时间戳 {m['created_at'][:19]}"

    await case("C04", "用户消息流式回复 / 状态机 / 时间戳", c04)

    # ---------- C05 插话取消 + 保留已生成部分 ----------
    async def c05() -> str:
        mark = c0.mark()
        sid = shared["session_a"]
        await c0.send({"type": "message:send", "session_id": sid, "content": "先讲讲 asyncio 的任务取消吧"})
        thinking = await c0.wait(
            lambda f: f.get("type") == "ai:status" and f["data"]["status"] == "thinking",
            8, "旧回复 thinking", mark,
        )
        old_mid = thinking["data"]["message_id"]
        await c0.wait_chunks(old_mid, 4)  # 故意在生成中途插话

        await c0.send({"type": "message:send", "session_id": sid, "content": "等一下，换个话题聊 SQLite WAL"})
        interrupted = await c0.wait(
            lambda f: f.get("type") == "ai:interrupted" and f["data"]["message_id"] == old_mid,
            8, "旧回复被中断", mark,
        )
        partial = interrupted["data"]["content"]
        assert len(partial) > 0, "被打断的回复必须保留已生成部分"

        row = query("SELECT status, content, meta FROM messages WHERE id = ?", (old_mid,))[0]
        meta = json.loads(row["meta"])
        assert row["status"] == "interrupted", f"DB 状态错误：{row['status']}"
        assert row["content"] == partial, "DB 内容与广播内容不一致"
        assert meta.get("reason") == "user_interrupt", meta
        assert meta.get("interrupted_at") == len(partial), meta

        new_done = await c0.wait(
            lambda f: f.get("type") == "ai:done" and f["data"]["message_id"] != old_mid,
            15, "插话后的新回复", mark,
        )
        new_mid = new_done["data"]["message_id"]
        assert new_mid > old_mid, "新回复 message_id 应大于被中断的回复"
        assert "打断" in new_done["data"]["content"], "新回复未体现被打断位置（上下文未生效）"
        shared["interrupted_mid"] = old_mid
        shared["new_mid"] = new_mid
        return f"旧任务取消成功：保留 {len(partial)} 字，DB status=interrupted，新回复 #{new_mid} 已接续"

    await case("C05", "插话取消任务 / 保留已生成部分 / 续答", c05)

    # ---------- C06 上下文重建（直接调用项目代码验证） ----------
    async def c06() -> str:
        from backend.ai_service import AIService, ReplyContext

        svc = AIService()
        ctx = ReplyContext(
            history=[
                {"role": "user", "content": "先讲讲 asyncio 的任务取消吧", "status": "complete"},
                {"role": "ai", "content": "关于取消机制，我正要说明 await 才是", "status": "interrupted"},
                {"role": "user", "content": "等一下，换个话题聊 SQLite WAL", "status": "complete"},
            ],
            trigger="user",
            user_text="等一下，换个话题聊 SQLite WAL",
            interrupted_content="关于取消机制，我正要说明 await 才是",
        )
        messages = svc.build_messages(ctx)
        system_text = messages[0]["content"]
        assistant_texts = [m["content"] for m in messages if m["role"] == "assistant"]
        assert "被打断" in system_text and "SQLite WAL" in system_text, system_text
        assert any("[回复在此处被用户打断" in t for t in assistant_texts), assistant_texts
        assert messages[-1]["role"] == "user" and "SQLite" in messages[-1]["content"]
        return f"build_messages() 生成 {len(messages)} 条上下文，含打断标记与用户新输入"

    await case("C06", "历史 + 打断位置 + 新输入的上下文重建", c06)

    # ---------- C07 多会话创建与切换 ----------
    async def c07() -> str:
        mark = c0.mark()
        await c0.send({"type": "session:create", "title": "验收会话 B"})
        created = await c0.wait(lambda f: f.get("type") == "session:created", 8, "会话 B", mark)
        sid_b = created["data"]["session"]["id"]
        shared["session_b"] = sid_b
        await c0.send({"type": "session:switch", "session_id": sid_b})
        hb = await c0.wait(
            lambda f: f.get("type") == "history" and f["data"]["session_id"] == sid_b,
            8, "B 的 history", mark,
        )
        assert len(hb["data"]["messages"]) <= 1, "B 应为独立空会话"
        await c0.send({"type": "session:switch", "session_id": shared["session_a"]})
        ha = await c0.wait(
            lambda f: f.get("type") == "history" and f["data"]["session_id"] == shared["session_a"],
            8, "A 的 history", mark,
        )
        msgs = ha["data"]["messages"]
        assert any(m["status"] == "interrupted" for m in msgs), "切回 A 后应保留被打断的消息"
        assert len(msgs) >= 5, f"A 的历史消息过少：{len(msgs)}"
        async with httpx.AsyncClient(timeout=8, trust_env=False) as http:
            data = (await http.get(http_url(base, "/api/sessions"))).json()
        assert len(data["sessions"]) >= 2, "会话数量不足"
        return f"会话数={len(data['sessions'])}，切回 A 恢复 {len(msgs)} 条消息（含 interrupted）"

    await case("C07", "多会话创建 / 切换 / 历史隔离", c07)

    # ---------- C08 断线重连与持久化 ----------
    async def c08() -> str:
        sid = shared["session_a"]
        before = query("SELECT id, role, status, content FROM messages WHERE session_id = ? ORDER BY id", (sid,))
        await c0.close()
        ws = await websockets.connect(ws_base, open_timeout=8)
        new_c = Client(ws)
        shared["client"] = new_c
        await new_c.wait(lambda f: f.get("type") == "hello", 8, "重连 hello")
        await new_c.send({"type": "session:switch", "session_id": sid})
        h = await new_c.wait(
            lambda f: f.get("type") == "history" and f["data"]["session_id"] == sid,
            8, "重连后 history",
        )
        after = h["data"]["messages"]
        assert len(after) == len(before), f"重连前后消息数不一致 {len(before)} vs {len(after)}"
        assert [m["id"] for m in after] == [r["id"] for r in before], "重连后消息顺序不一致"
        assert any(m["status"] == "interrupted" for m in after), "中断标记未持久化"
        assert TEST_DB.exists(), "数据库文件不存在"
        return f"断线重连后完整恢复 {len(after)} 条消息，中断标记仍在，DB={TEST_DB.name}"

    await case("C08", "断线重连 / SQLite 持久化", c08)

    c1: Client = shared["client"]

    # ---------- C09 时间戳与消息顺序 ----------
    async def c09() -> str:
        sid = shared["session_a"]
        rows = query("SELECT id, created_at, status FROM messages WHERE session_id = ? ORDER BY id", (sid,))
        ids = [r["id"] for r in rows]
        assert ids == sorted(ids) and len(set(ids)) == len(ids), "消息 id 顺序异常"
        for r in rows:
            assert "T" in r["created_at"] and len(r["created_at"]) >= 19, r["created_at"]
            assert r["status"] in {"complete", "interrupted", "streaming"}, r["status"]
        return f"{len(rows)} 条消息时间戳与自增 id 顺序均合法"

    await case("C09", "时间戳 / 历史顺序 / 状态合法性", c09)

    # ---------- C10 异常输入处理 ----------
    async def c10() -> str:
        mark = c1.mark()
        sid = shared["session_a"]
        # 只统计 user 消息：AI 的空闲主动询问属于合法自动消息，不应算作「非法输入污染」
        count_before = query(
            "SELECT COUNT(*) AS n FROM messages WHERE session_id = ? AND role = 'user'", (sid,)
        )[0]["n"]

        checks = [
            ({"type": "message:send", "session_id": sid, "content": ""}, "EMPTY_MESSAGE"),
            ({"type": "message:send", "session_id": sid, "content": "   "}, "EMPTY_MESSAGE"),
            ({"type": "message:send", "session_id": sid, "content": "x" * 2500}, "MESSAGE_TOO_LONG"),
            ({"type": "no-such-type"}, "UNKNOWN_TYPE"),
            ({"type": "message:send", "session_id": "not-exist", "content": "hi"}, "SESSION_NOT_FOUND"),
        ]
        for payload, code in checks:
            m = c1.mark()
            await c1.send(payload)
            err = await c1.wait(
                lambda f, code=code: f.get("type") == "error" and f["data"].get("code") == code,
                8, f"error {code}", m,
            )
            assert err["data"]["message"]
        m = c1.mark()
        await c1.send_raw("{not valid json")
        await c1.wait(
            lambda f: f.get("type") == "error" and f["data"].get("code") == "BAD_FRAME",
            8, "error BAD_FRAME", m,
        )
        count_after = query(
            "SELECT COUNT(*) AS n FROM messages WHERE session_id = ? AND role = 'user'", (sid,)
        )[0]["n"]
        assert count_after == count_before, "非法输入不应写入用户历史"
        await c1.send({"type": "ping"})
        await c1.wait(lambda f: f.get("type") == "pong", 8, "pong", mark)
        return "空消息/超长/未知帧/畸形 JSON/不存在会话/心跳 共 7 项均正确响应，历史未被污染"

    await case("C10", "空消息 / 异常帧 / 断连处理", c10)

    # ---------- C11 空闲主动询问 ----------
    async def c11() -> str:
        await c1.close()
        ws = await websockets.connect(ws_base, open_timeout=8)
        idle_c = Client(ws)
        try:
            await idle_c.wait(lambda f: f.get("type") == "hello", 8, "hello")
            mark = idle_c.mark()
            await idle_c.send({"type": "session:create", "title": "空闲验收"})
            created = await idle_c.wait(lambda f: f.get("type") == "session:created", 8, "created", mark)
            sid = created["data"]["session"]["id"]
            await idle_c.send({"type": "session:switch", "session_id": sid})
            await idle_c.wait(
                lambda f: f.get("type") == "history" and f["data"]["session_id"] == sid,
                8, "history", mark,
            )
            greet = await idle_c.wait(
                lambda f: f.get("type") == "ai:done", 15, "greeting 完成", mark,
            )
            assert greet["data"]["content"], "greeting 无内容"
            # 此后完全不发任何用户消息，等待 idle 触发
            proactive = await idle_c.wait(
                lambda f: f.get("type") == "ai:proactive" and f["data"].get("trigger") == "idle",
                idle_wait + 8, "空闲主动询问", mark,
            )
            mid = proactive["data"]["message_id"]
            done = await idle_c.wait(
                lambda f: f.get("type") == "ai:done" and f["data"]["message_id"] == mid,
                15, "主动询问完成", mark,
            )
            assert len(idle_c.chunks(mid, mark)) >= 5, "主动询问未走流式"
            user_msgs = query(
                "SELECT COUNT(*) AS n FROM messages WHERE session_id = ? AND role = 'user'", (sid,)
            )[0]["n"]
            assert user_msgs == 0, "空闲询问必须由 AI 主动发起，不能由用户消息触发"
            # 继续静默远超旧冷却时间，验证「一轮沉默只问一次」不会刷屏落库
            before = query(
                "SELECT COUNT(*) AS n FROM messages WHERE session_id = ? AND role = 'ai'", (sid,)
            )[0]["n"]
            await asyncio.sleep(idle_wait * 2 + 3)
            after = query(
                "SELECT COUNT(*) AS n FROM messages WHERE session_id = ? AND role = 'ai'", (sid,)
            )[0]["n"]
            assert after == before == 2, (
                f"一轮沉默只应产生 greeting + 1 次主动询问，实际 {before} → {after}"
            )
            return (
                f"静默 {idle_wait}s 后 AI 主动流式询问：{done['data']['content'][:24]}…；"
                f"再静默 {idle_wait * 2 + 3:.0f}s 无重复消息（AI 消息数 {after}）"
            )
        finally:
            await idle_c.close()

    await case("C11", "长时间无输入 → AI 主动询问", c11)

    # ---------- C12 深色模式 / 界面元素（静态代码检查） ----------
    async def c12() -> str:
        html = (ROOT / "frontend" / "index.html").read_text(encoding="utf-8")
        css = (ROOT / "frontend" / "style.css").read_text(encoding="utf-8")
        js = (ROOT / "frontend" / "app.js").read_text(encoding="utf-8")
        for token in ("session-list", "messages", "input", "theme-btn", "send-btn"):
            assert token in html, f"index.html 缺少 {token}"
        assert 'html[data-theme="dark"]' in css and "--bg:" in css, "缺少深色主题变量"
        assert "localStorage" in js and "dataset.theme" in js, "深色模式未持久化"
        assert "textContent" in js and "createElement" in js, "需使用 textContent 创建 DOM 防 XSS"
        assert "close" in js and "WebSocket" in js, "缺少断线重连逻辑"
        return "深浅色 CSS 变量 / localStorage 持久化 / textContent 防 XSS / 重连 均在源码中确认"

    await case("C12", "深色模式与界面（静态源码检查）", c12)

    # ---------- C13 数据库结构与 WAL ----------
    async def c13() -> str:
        assert TEST_DB.exists(), "数据库文件未生成"
        conn = sqlite3.connect(str(TEST_DB))
        try:
            mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
            sessions_cols = {r[1] for r in conn.execute("PRAGMA table_info(sessions)")}
            messages_cols = {r[1] for r in conn.execute("PRAGMA table_info(messages)")}
            indexes = {r[1] for r in conn.execute("PRAGMA index_list(messages)")}
        finally:
            conn.close()
        assert mode.lower() == "wal", f"WAL 未启用：{mode}"
        assert {"id", "title", "created_at", "updated_at"} <= sessions_cols
        assert {"id", "session_id", "role", "content", "status", "created_at", "meta"} <= messages_cols
        assert "idx_messages_session_id" in indexes, "缺少消息索引"
        return f"journal_mode={mode}，sessions {len(sessions_cols)} 列 / messages {len(messages_cols)} 列，索引齐全"

    await case("C13", "数据库表结构与 WAL 模式", c13)
    return results


def start_server(port: int) -> tuple[subprocess.Popen, Any]:
    # 复用固定测试库并用 SQL 清空，而不是删除文件：
    # 某些运行环境（含本项目的沙箱）会拦截 unlink，且被占用的 db 无法删除。
    if TEST_DB.exists():
        conn = sqlite3.connect(str(TEST_DB))
        try:
            conn.execute("DELETE FROM messages")
            conn.execute("DELETE FROM sessions")
            conn.commit()
        except sqlite3.OperationalError:
            pass  # 文件存在但尚未建表，交给服务启动时建表
        finally:
            conn.close()
    env = os.environ.copy()
    env.update(
        {
            "ALCHEMYST_MOCK": "true",
            "ALCHEMYST_API_KEY": "",
            # 显式屏蔽 .env 中的真实密钥：本验收脚本永远不发起真实模型调用
            "DEEPSEEK_MOCK": "true",
            "DEEPSEEK_API_KEY": "",
            "IDLE_TIMEOUT_SECONDS": "3",
            "MOCK_CHUNK_DELAY": "0.03",
            "MAX_MESSAGE_LENGTH": "2000",
            "ALCHEMYST_DB_PATH": str(TEST_DB),
        }
    )
    log_file = open(ROOT / "data" / "test_server.log", "w", encoding="utf-8")
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "backend.main:app",
         "--host", "127.0.0.1", "--port", str(port), "--log-level", "warning"],
        cwd=str(ROOT),
        env=env,
        stdout=log_file,
        stderr=subprocess.STDOUT,
    )
    return proc, log_file


def wait_ready(base: str, timeout: float = 25) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            r = httpx.get(http_url(base, "/api/health"), timeout=2, trust_env=False)
            if r.status_code == 200:
                return
        except Exception:
            pass
        time.sleep(0.3)
    raise RuntimeError(f"服务在 {timeout}s 内未就绪，请查看 data/test_server.log")


def main() -> int:
    parser = argparse.ArgumentParser(description="Alchemyst AI 真实端到端验收")
    parser.add_argument("--external", action="store_true", help="连接已运行的服务，不自行启动")
    parser.add_argument("--url", default="http://127.0.0.1:8000", help="external 模式的服务地址")
    parser.add_argument("--port", type=int, default=8765, help="自启动模式的端口")
    parser.add_argument("--idle-wait", type=float, default=6.0, help="空闲询问等待秒数")
    args = parser.parse_args()

    proc = None
    log_file = None
    base = args.url if args.external else f"http://127.0.0.1:{args.port}"
    try:
        if args.external:
            print(f"[INFO] external 模式：连接 {base}", flush=True)
        else:
            proc, log_file = start_server(args.port)
            print(f"[INFO] 已启动隔离测试服务 {base}（PID {proc.pid}）", flush=True)
            wait_ready(base)
        results = asyncio.run(run_cases(base, args.idle_wait))
    except Exception as exc:  # noqa: BLE001
        results = [{"id": "FATAL", "name": "测试执行", "passed": False,
                    "detail": f"{type(exc).__name__}: {exc}"}]
        print(f"[FAIL] FATAL {type(exc).__name__}: {exc}", flush=True)
    finally:
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=6)
            except subprocess.TimeoutExpired:
                proc.kill()
            print("[INFO] 测试服务已关闭", flush=True)
        if log_file is not None:
            log_file.close()

    passed = sum(1 for r in results if r["passed"])
    payload = {
        "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
        "mode": "mock (无密钥，明确标注的本地模拟流式)",
        "base_url": base,
        "total": len(results),
        "passed": passed,
        "failed": len(results) - passed,
        "results": results,
    }
    RESULTS_JSON.parent.mkdir(parents=True, exist_ok=True)
    RESULTS_JSON.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n===== 汇总：{passed}/{len(results)} 通过 =====", flush=True)
    print(f"真实结果已写入 {RESULTS_JSON}", flush=True)
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
