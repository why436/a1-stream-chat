#!/usr/bin/env python3
"""scripts/concurrency_test.py — 并发控制与会话归属专项压力测试

针对答辩反馈的两个扣分点写的**真实压力测试**（不是静态代码检查）：
  · 并发控制不合理 / 锁的使用不一致 / 线程可能出问题
  · 前端「画的是一个会话，显示的是另一个会话的内容」

真实拉起隔离服务（独立端口 / 独立 DB / 明确标注的 MOCK 模式），用多个真实
WebSocket 连接同时打帧，检查 WS 帧、SQLite 状态与真实浏览器 DOM 三方一致。
结果写 docs/concurrency_test_results.json，不伪造通过。

用法：
    python scripts/concurrency_test.py
"""
from __future__ import annotations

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

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
from smoke_test import Client, http_url  # noqa: E402  复用已验证的 WS 帧客户端

PORT = 8791
BASE = f"http://127.0.0.1:{PORT}"
WS_BASE = f"ws://127.0.0.1:{PORT}/ws"
TEST_DB = ROOT / "data" / "concurrency_test.db"
RESULTS_JSON = ROOT / "docs" / "concurrency_test_results.json"
LOG_FILE = ROOT / "data" / "concurrency_server.log"

SESSION_FRAMES = {
    "message:user", "history", "ai:proactive", "ai:status",
    "ai:chunk", "ai:done", "ai:interrupted",
}


def start_server() -> tuple[subprocess.Popen, Any]:
    if TEST_DB.exists():
        conn = sqlite3.connect(str(TEST_DB))
        try:
            conn.execute("DELETE FROM messages")
            conn.execute("DELETE FROM sessions")
            conn.commit()
        except sqlite3.OperationalError:
            pass
        finally:
            conn.close()
    env = os.environ.copy()
    env.update({
        "ALCHEMYST_MOCK": "true",
        "DEEPSEEK_MOCK": "true",
        "ZHIPU_MOCK": "true",
        "ALCHEMYST_API_KEY": "",
        "DEEPSEEK_API_KEY": "",
        # 显式屏蔽 .env 中的真实密钥：本测试永不发起真实模型调用
        "ZHIPUAI_API_KEY": "",
        "IDLE_TIMEOUT_SECONDS": "120",     # 排除主动询问干扰
        "MOCK_CHUNK_DELAY": "0.05",        # 让一次生成持续数秒，便于并发插话
        "ALCHEMYST_DB_PATH": str(TEST_DB),
    })
    log = open(LOG_FILE, "w", encoding="utf-8")
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "backend.main:app",
         "--host", "127.0.0.1", "--port", str(PORT), "--log-level", "warning"],
        cwd=str(ROOT), env=env, stdout=log, stderr=subprocess.STDOUT,
    )
    return proc, log


def wait_ready(timeout: float = 25) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if httpx.get(f"{BASE}/api/health", timeout=2, trust_env=False).status_code == 200:
                return
        except Exception:
            pass
        time.sleep(0.3)
    raise RuntimeError(f"服务在 {timeout}s 内未就绪，请查看 {LOG_FILE}")


def query(sql: str, args: tuple = ()) -> list[dict[str, Any]]:
    conn = sqlite3.connect(str(TEST_DB))
    conn.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in conn.execute(sql, args).fetchall()]
    finally:
        conn.close()


async def connect() -> Client:
    ws = await websockets.connect(WS_BASE, open_timeout=8)
    c = Client(ws)
    await c.wait(lambda f: f.get("type") == "hello", 8, "hello")
    return c


async def create_and_switch(c: Client, title: str) -> tuple[str, dict]:
    mark = c.mark()
    await c.send({"type": "session:create", "title": title})
    created = await c.wait(lambda f: f.get("type") == "session:created", 8, "created", mark)
    sid = created["data"]["session"]["id"]
    await c.send({"type": "session:switch", "session_id": sid})
    hist = await c.wait(
        lambda f: f.get("type") == "history" and f["data"]["session_id"] == sid,
        8, "history", mark,
    )
    return sid, hist


def frames_of(c: Client, min_seq: int = 0) -> list[tuple[int, dict]]:
    return [(s, f) for s, f in c.frames if s > min_seq]


def session_frames(c: Client, min_seq: int = 0) -> list[tuple[int, dict]]:
    return [(s, f) for s, f in frames_of(c, min_seq) if f.get("type") in SESSION_FRAMES]


# ---------------- 用例 ----------------

async def p01_concurrent_interrupts() -> str:
    """多连接同时插话：不丢用户消息、不并发写同一条、无过期块、无双任务。"""
    clients = [await connect() for _ in range(3)]
    try:
        sid, _ = await create_and_switch(clients[0], "并发插话")
        for c in clients[1:]:
            await c.send({"type": "session:switch", "session_id": sid})
            await c.wait(
                lambda f, s=sid: f.get("type") == "history" and f["data"]["session_id"] == s,
                8, "history",
            )
        # 等 greeting 进入生成态，再让 3 个连接同时打 6 条消息
        await clients[0].wait(
            lambda f: f.get("type") == "ai:status" and f["data"]["status"] == "thinking",
            8, "greeting 开始",
        )
        mark = min(c.mark() for c in clients)
        sends = []
        for i, c in enumerate(clients):
            for j in range(2):
                sends.append(c.send({
                    "type": "message:send", "session_id": sid,
                    "content": f"并发输入{i}-{j}",
                }))
        await asyncio.gather(*sends)

        # 等最后一条回复定稿（MOCK 每块 0.05s，回复约 70 块 → ~3.5s）
        await clients[0].wait(
            lambda f: f.get("type") == "ai:status" and f["data"]["status"] == "done",
            20, "最后一轮回复完成", mark,
        )
        await asyncio.sleep(0.6)

        users = query(
            "SELECT content FROM messages WHERE session_id=? AND role='user' ORDER BY id", (sid,)
        )
        assert len(users) == 6, f"并发插话丢了用户消息：期望 6，实际 {len(users)}"
        assert {u["content"] for u in users} == {
            f"并发输入{i}-{j}" for i in range(3) for j in range(2)
        }, "并发落库内容不一致"

        rows = query(
            "SELECT id, status FROM messages WHERE session_id=? AND role='ai' ORDER BY id", (sid,)
        )
        complete = [r for r in rows if r["status"] == "complete"]
        assert len(complete) == 1, (
            f"同一会话应只有一个最终 complete 回复，实际 {len(complete)}：{rows}"
        )
        assert not [r for r in rows if r["status"] == "streaming"], "存在未定稿的 streaming 僵尸行"

        all_frames = [f for c in clients for _, f in frames_of(c, mark)]
        assert not [f for f in all_frames if (f.get("data") or {}).get("code") == "INTERNAL_ERROR"], (
            "并发期间出现服务端 INTERNAL_ERROR"
        )
        for _, f in frames_of(clients[0], mark):
            if f.get("type") in SESSION_FRAMES:
                assert (f.get("data") or {}).get("session_id") == sid, (
                    f"会话帧缺少/错填 session_id：{f['type']}"
                )

        # 过期块：以该 message_id 的 ai:interrupted 帧为界，之后不应再有它的 chunk
        interrupted_seq = {
            (f.get("data") or {}).get("message_id"): s
            for s, f in frames_of(clients[0], mark)
            if f.get("type") == "ai:interrupted"
        }
        stale = [
            (s, f) for s, f in frames_of(clients[0], mark)
            if f.get("type") == "ai:chunk"
            and (f.get("data") or {}).get("message_id") in interrupted_seq
            and s > interrupted_seq[(f.get("data") or {}).get("message_id")]
        ]
        assert not stale, f"中断后仍广播了 {len(stale)} 个过期块"
        return (
            f"3 连接 / 6 条并发插话：用户消息 6/6 落库，AI 消息 {len(rows)} 条中"
            f"仅 1 条 complete、0 条 streaming、0 个过期块、0 个 INTERNAL_ERROR"
        )
    finally:
        for c in clients:
            await c.close()


async def p02_session_isolation() -> str:
    """两个会话同时生成：帧绝不互相串台，且每帧 session_id 正确。"""
    a, b = await connect(), await connect()
    try:
        sid_a, _ = await create_and_switch(a, "隔离A")
        sid_b, _ = await create_and_switch(b, "隔离B")
        mark_b = b.mark()
        await a.send({"type": "message:send", "session_id": sid_a, "content": "A 的独立问题"})
        await b.send({"type": "message:send", "session_id": sid_b, "content": "B 的独立问题"})
        await a.wait(
            lambda f: f.get("type") == "ai:status" and f["data"]["status"] == "done",
            20, "A 完成",
        )
        await b.wait(
            lambda f: f.get("type") == "ai:status" and f["data"]["status"] == "done",
            20, "B 完成",
        )
        b_sf = session_frames(b, mark_b)
        leaked = [(s, f) for s, f in b_sf if (f.get("data") or {}).get("session_id") == sid_a]
        assert not leaked, f"B 连接收到 {len(leaked)} 个 A 会话帧：{leaked[:2]}"
        assert all((f.get("data") or {}).get("session_id") == sid_b for _, f in b_sf), (
            "B 连接收到未标注或错标注的会话帧"
        )
        a_sf = session_frames(a)
        assert all((f.get("data") or {}).get("session_id") == sid_a for _, f in a_sf), (
            "A 连接收到未标注或错标注的会话帧"
        )
        contents = {
            r["session_id"]: r["content"]
            for r in query("SELECT session_id, content FROM messages WHERE role='ai' AND status='complete'")
            if r["session_id"] in (sid_a, sid_b)
        }
        assert "A 的独立问题" in contents.get(sid_a, ""), "A 会话回复内容不对"
        assert "A 的独立问题" not in contents.get(sid_b, ""), "A 的内容串进了 B 会话"
        return (
            f"A/B 双会话并行流式：B 收到 {len(b_sf)} 个会话帧，0 个来自 A；"
            f"DB 内容互不混串，全部帧 session_id 正确"
        )
    finally:
        await a.close()
        await b.close()


async def p03_fast_switch() -> str:
    """生成中快速切换会话：解绑后不再收到旧会话帧，切回来历史正确。"""
    c = await connect()
    try:
        sid_a, _ = await create_and_switch(c, "快速切换A")
        sid_b, _ = await create_and_switch(c, "快速切换B")
        await c.send({"type": "session:switch", "session_id": sid_a})
        await c.send({"type": "message:send", "session_id": sid_a, "content": "切换期间仍在生成"})
        # A 正在生成时立刻切到 B
        pre = c.mark()
        await c.send({"type": "session:switch", "session_id": sid_b})
        # 以「服务端确认切换」的 history 帧为分界：此前属于网络在途帧，
        # 此后仍收到 A 的帧才是真正的服务端归属缺陷。
        # 必须限定 min_seq，否则会命中此前创建 B 时那条旧 history。
        await c.wait(
            lambda f, s=sid_b: f.get("type") == "history" and f["data"]["session_id"] == s,
            8, "切到 B 的 history", pre,
        )
        mark = c.mark()
        await asyncio.sleep(1.5)  # 覆盖 A 后续大量 chunk 的时间窗
        after = session_frames(c, mark)
        leaked = [f for _, f in after if (f.get("data") or {}).get("session_id") == sid_a]
        assert not leaked, f"切到 B 后仍收到 {len(leaked)} 个 A 的会话帧：{leaked[:6]}"
        assert all((f.get("data") or {}).get("session_id") == sid_b for _, f in after), (
            "切换后出现无归属会话帧"
        )
        # 切回 A：history 必须是 A 的消息，不是 B 的
        await c.send({"type": "session:switch", "session_id": sid_a})
        hist = await c.wait(
            lambda f, s=sid_a: f.get("type") == "history" and f["data"]["session_id"] == s,
            8, "切回 A 的 history", mark,
        )
        ids = [m["id"] for m in hist["data"]["messages"]]
        db_ids = [r["id"] for r in query(
            "SELECT id FROM messages WHERE session_id=? ORDER BY id", (sid_a,)
        )]
        assert ids == db_ids, "切回 A 的 history 与数据库不一致"
        return (
            f"生成中 A→B 切换：后续 {len(after)} 个会话帧全部属于 B、0 个 A 泄漏；"
            f"切回 A 恢复 {len(ids)} 条正确消息"
        )
    finally:
        await c.close()


async def p04_delete_race() -> str:
    """生成中删除会话：任务被取消、无僵尸行、无后续帧、服务仍可用。"""
    c = await connect()
    try:
        sid, _ = await create_and_switch(c, "删除竞态")
        await c.send({"type": "message:send", "session_id": sid, "content": "删除时的在途生成"})
        await c.wait(
            lambda f: f.get("type") == "ai:chunk" and f["data"]["session_id"] == sid,
            10, "删除前已有块",
        )
        mark = c.mark()
        await c.send({"type": "session:delete", "session_id": sid})
        # 以「服务端确认删除」的全局列表为分界，排除删除命令到达前的在途帧
        await c.wait(
            lambda f, s=sid: f.get("type") == "session:list"
            and all(x["id"] != s for x in (f.get("data") or {}).get("sessions", [])),
            8, "删除后的会话列表", mark,
        )
        confirmed = c.mark()
        await asyncio.sleep(1.2)
        assert not query("SELECT id FROM sessions WHERE id=?", (sid,)), "会话未删除"
        assert not query("SELECT id FROM messages WHERE session_id=?", (sid,)), "级联删除未生效"
        leaked = [
            f for _, f in session_frames(c, confirmed)
            if (f.get("data") or {}).get("session_id") == sid
        ]
        assert not leaked, f"删除后仍收到 {len(leaked)} 个旧会话帧"
        # 服务未被异常拖死，还能建新会话并正常生成
        sid2, _ = await create_and_switch(c, "删除后仍可用")
        await c.send({"type": "message:send", "session_id": sid2, "content": "删除后继续"})
        await c.wait(
            lambda f: f.get("type") == "ai:status" and f["data"]["status"] == "done",
            20, "删除后新会话完成", mark,
        )
        return "生成中删除：级联删除干净、0 个残留帧、无 streaming 僵尸行，新会话可正常生成"
    finally:
        await c.close()


async def p05_multi_connection() -> str:
    """同一会话多连接：广播序列与 session_id 完全一致。"""
    a, b = await connect(), await connect()
    try:
        sid, _ = await create_and_switch(a, "多连接广播")
        await b.send({"type": "session:switch", "session_id": sid})
        await b.wait(
            lambda f, s=sid: f.get("type") == "history" and f["data"]["session_id"] == s,
            8, "history",
        )
        mark_a, mark_b = a.mark(), b.mark()
        await a.send({"type": "message:send", "session_id": sid, "content": "广播一致性"})
        await b.wait(
            lambda f: f.get("type") == "ai:status" and f["data"]["status"] == "done",
            20, "完成", mark_b,
        )
        ca = [(f["data"]["message_id"], f["data"]["delta"]) for _, f in frames_of(a, mark_a)
              if f.get("type") == "ai:chunk"]
        cb = [(f["data"]["message_id"], f["data"]["delta"]) for _, f in frames_of(b, mark_b)
              if f.get("type") == "ai:chunk"]
        assert ca and ca == cb, f"两连接 chunk 序列不一致（{len(ca)} vs {len(cb)}）"
        return f"同会话 2 连接收到完全相同的 {len(ca)} 个增量块，顺序与 message_id 一致"
    finally:
        await a.close()
        await b.close()


def p06_browser_guard() -> str:
    """真实浏览器：A 生成中切到 B，DOM 里不得出现 A 的任何气泡 / 文本。"""
    from playwright.sync_api import sync_playwright

    errors: list[str] = []
    with sync_playwright() as pw:
        browser = pw.chromium.launch(channel="msedge", headless=True)
        page = browser.new_page(viewport={"width": 960, "height": 620})
        page.on("console", lambda m: errors.append(m.text) if m.type == "error" else None)
        try:
            page.goto(BASE, wait_until="domcontentloaded", timeout=20000)
            page.wait_for_function(
                "() => document.querySelector('#conn-text')?.textContent === '已连接'",
                timeout=20000,
            )
            page.wait_for_function(
                "() => document.querySelectorAll('#messages .message').length > 0", timeout=20000,
            )
            page.locator("#input").fill("串台探针-旧会话内容")
            page.locator("#send-btn").click()
            # 立刻新建并切到另一个会话（前端 session:created → switchSession → 清屏）
            page.locator("#new-session-btn").click()
            page.wait_for_function(
                "() => document.querySelector('#ai-status-text')?.textContent?.includes('历史已加载')"
                " || document.querySelectorAll('#messages .message').length > 0",
                timeout=20000,
            )
            page.wait_for_timeout(1800)  # 覆盖旧会话后续 chunk 的时间窗
            text = page.locator("#messages").inner_text()
            assert "串台探针-旧会话内容" not in text, "B 界面出现了 A 会话的用户消息"
            ids = page.eval_on_selector_all(
                "#messages .message", "els => els.map(e => e.dataset.messageId)"
            )
            assert len(ids) == len(set(ids)), "B 界面出现重复 message_id 气泡"
            assert not errors, f"浏览器控制台报错：{errors[:2]}"
            return (
                f"A 生成中切换到 B：B 的 {len(ids)} 个气泡无重复、无 A 的文本残留，"
                f"console error=0"
            )
        finally:
            browser.close()


CASES: list[tuple[str, str, Callable]] = [
    ("P01", "多连接并发插话原子性", p01_concurrent_interrupts),
    ("P02", "双会话并行生成帧隔离", p02_session_isolation),
    ("P03", "生成中快速切换会话不串台", p03_fast_switch),
    ("P04", "生成中删除会话竞态", p04_delete_race),
    ("P05", "同会话多连接广播一致性", p05_multi_connection),
]


async def run_cases() -> list[dict[str, Any]]:
    results = []
    for cid, name, fn in CASES:
        started = time.monotonic()
        try:
            detail = await fn()
            results.append({"id": cid, "name": name, "passed": True, "detail": detail,
                            "elapsed_ms": int((time.monotonic() - started) * 1000)})
            print(f"[PASS] {cid} {name} -> {detail}", flush=True)
        except Exception as exc:  # noqa: BLE001
            detail = f"{type(exc).__name__}: {exc}"
            results.append({"id": cid, "name": name, "passed": False, "detail": detail,
                            "elapsed_ms": int((time.monotonic() - started) * 1000)})
            print(f"[FAIL] {cid} {name} -> {detail}", flush=True)
    return results


def main() -> int:
    proc, log = start_server()
    print(f"[INFO] 已启动隔离并发测试服务 {BASE}（PID {proc.pid}）", flush=True)
    results: list[dict[str, Any]] = []
    try:
        wait_ready()
        results = asyncio.run(run_cases())
        # 浏览器用例放在最后、服务仍运行时同步执行；CI 无 Playwright/Edge 时
        # 明确记为 SKIPPED（不计通过、不冒充已测），本地实测仍是 6 项全跑。
        started = time.monotonic()
        try:
            detail = p06_browser_guard()
            results.append({"id": "P06", "name": "真实浏览器会话归属守卫", "passed": True,
                            "detail": detail, "elapsed_ms": int((time.monotonic() - started) * 1000)})
            print(f"[PASS] P06 真实浏览器会话归属守卫 -> {detail}", flush=True)
        except Exception as exc:  # noqa: BLE001
            no_browser = isinstance(exc, ImportError) or "playwright" in str(exc).lower() or "executable doesn't exist" in str(exc)
            if no_browser:
                results.append({"id": "P06", "name": "真实浏览器会话归属守卫",
                                "passed": None, "skipped": True,
                                "detail": f"SKIPPED：本环境无 Playwright/Edge（{exc}）",
                                "elapsed_ms": int((time.monotonic() - started) * 1000)})
                print(f"[SKIP] P06 真实浏览器会话归属守卫 -> 本环境无 Playwright/Edge", flush=True)
            else:
                detail = f"{type(exc).__name__}: {exc}"
                results.append({"id": "P06", "name": "真实浏览器会话归属守卫", "passed": False,
                                "detail": detail, "elapsed_ms": int((time.monotonic() - started) * 1000)})
                print(f"[FAIL] P06 真实浏览器会话归属守卫 -> {detail}", flush=True)
    except Exception as exc:  # noqa: BLE001
        results.append({"id": "FATAL", "name": "测试执行", "passed": False,
                        "detail": f"{type(exc).__name__}: {exc}", "elapsed_ms": 0})
        print(f"[FAIL] FATAL {type(exc).__name__}: {exc}", flush=True)
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=6)
        except subprocess.TimeoutExpired:
            proc.kill()
        log.close()
        print("[INFO] 并发测试服务已关闭", flush=True)

    passed = sum(1 for r in results if r["passed"] is True)
    skipped = sum(1 for r in results if r.get("skipped"))
    failed = sum(1 for r in results if r["passed"] is False)
    payload = {
        "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
        "mode": "mock (无密钥，明确标注的本地模拟流式；本测试不发起真实模型调用)",
        "base_url": BASE,
        "focus": "并发控制锁序 / 插话原子性 / 会话帧归属 / 浏览器串台",
        "total": len(results),
        "passed": passed,
        "skipped": skipped,
        "failed": failed,
        "browser_layer": "executed" if not skipped else "skipped: CI 环境无 Playwright/Edge",
        "results": results,
    }
    RESULTS_JSON.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n===== 汇总：{passed}/{len(results)} 通过，{skipped} 跳过，{failed} 失败 =====", flush=True)
    print(f"真实结果已写入 {RESULTS_JSON}", flush=True)
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
