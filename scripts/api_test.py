"""api_test.py — 真实大模型 API 模式的 5 项端到端验收。

前置条件（缺一即拒绝执行，绝不伪造结果）：
  1. 项目根 .env 由本人填入真实 API Key，且 ALCHEMYST_MOCK / AI_MOCK 为 false；
  2. 服务已重启：GET /api/health 返回 mode=api。

运行：python scripts/api_test.py [--url http://127.0.0.1:8000]

安全约定：本脚本**不读取、不显示、不打印、不记录、不上传 API Key**。
它只通过 HTTP 健康检查与 WebSocket 帧观察行为；结果 JSON 只保存布尔值、
长度与状态，不保存回复全文，也不保存任何环境变量。
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sqlite3
import sys
from pathlib import Path
from typing import Any, Callable

import httpx
import websockets

ROOT = Path(__file__).resolve().parent.parent
DB_PATH = ROOT / "data" / "chat.db"
RESULT_PATH = ROOT / "docs" / "api_test_results.json"


class Client:
    """后台收帧 + 按条件等待，索引 mark 避免重复消费同一帧。"""

    def __init__(self, ws: Any) -> None:
        self.ws = ws
        self.frames: list[dict[str, Any]] = []
        self._reader = asyncio.create_task(self._read())

    async def _read(self) -> None:
        try:
            async for raw in self.ws:
                self.frames.append(json.loads(raw))
        except Exception:  # 连接关闭 / 上游异常由 wait 的断言如实暴露
            pass

    def mark(self) -> int:
        return len(self.frames)

    async def send(self, frame: dict[str, Any]) -> None:
        await self.ws.send(json.dumps(frame))

    async def wait(
        self, pred: Callable[[dict], bool], timeout: float, label: str, since: int = 0
    ) -> dict:
        loop = asyncio.get_running_loop()
        end = loop.time() + timeout
        while loop.time() < end:
            for f in self.frames[since:]:
                if f.get("type") == "error":
                    raise AssertionError(f"服务端返回错误帧：{f.get('data')}")
                if pred(f):
                    return f
            await asyncio.sleep(0.05)
        raise AssertionError(f"等待超时（{timeout}s）：{label}")

    def count(self, frame_type: str, since: int = 0) -> int:
        return sum(1 for f in self.frames[since:] if f.get("type") == frame_type)

    async def close(self) -> None:
        try:
            await self.ws.close()
        except Exception:
            pass
        self._reader.cancel()


def query(sql: str, args: tuple = ()) -> list[dict]:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in conn.execute(sql, args).fetchall()]
    finally:
        conn.close()


def build_context_check(sid: str) -> dict:
    """离线验证「历史 + 打断标记」确实被注入模型上下文，不发起任何请求。

    AIService.__new__ 刻意绕过 __init__，因此本函数不读取任何环境变量 / 密钥。
    """
    from backend.ai_service import AIService, ReplyContext

    rows = query(
        "SELECT role, content, status FROM messages WHERE session_id = ? ORDER BY id", (sid,)
    )
    ai = AIService.__new__(AIService)
    ctx = ReplyContext(history=rows, trigger="user", user_text="继续")
    msgs = ai.build_messages(ctx)
    joined = "\n".join(m["content"] for m in msgs)
    return {
        "history_rows": len(rows),
        "messages_sent_to_model": len(msgs),
        "has_user_turns": sum(1 for m in msgs if m["role"] == "user"),
        "has_interrupted_marker": "被用户打断" in joined,
    }


async def run(base: str) -> list[dict]:
    ws_url = base.replace("http://", "ws://").replace("https://", "wss://") + "/ws"
    results: list[dict] = []

    async def case(cid: str, name: str, fn: Callable[[], Any]) -> None:
        try:
            detail = await fn()
            results.append({"id": cid, "name": name, "passed": True, "detail": detail})
            print(f"[PASS] {cid} {name} -> {detail}", flush=True)
        except Exception as exc:  # noqa: BLE001
            results.append(
                {"id": cid, "name": name, "passed": False,
                 "detail": f"{type(exc).__name__}: {exc}"}
            )
            print(f"[FAIL] {cid} {name} -> {type(exc).__name__}: {exc}", flush=True)

    ws = await websockets.connect(ws_url, proxy=None, open_timeout=10)
    c = Client(ws)
    sid = ""

    try:
        m0 = c.mark()
        hello = await c.wait(lambda f: f.get("type") == "hello", 10, "hello")

        async def t1() -> str:
            d = hello["data"]
            assert d.get("mode") == "api", f"hello.mode={d.get('mode')}，不是真实 API 模式"
            assert not any("key" in str(k).lower() for k in d), "hello 帧不得包含密钥字段"
            return f"hello.mode=api，模型={d.get('model')}，未下发任何密钥字段"

        await case("A01", "真实模型连接与密钥不下发", t1)

        await c.send({"type": "session:create", "title": "真实API验收"})
        created = await c.wait(
            lambda f: f.get("type") == "session:created", 15, "session:created", m0
        )
        sid = created["data"]["session"]["id"]
        await c.send({"type": "session:switch", "session_id": sid})
        await c.wait(
            lambda f: f.get("type") == "history" and f["data"].get("session_id") == sid,
            15, "history", m0,
        )
        # 新建会话会触发一次 AI 主动问候（真实调用，可能产生费用）
        await c.wait(lambda f: f.get("type") == "ai:done", 90, "greeting 完成", m0)

        answers: list[str] = []
        chunk_counts: list[int] = []

        async def t2() -> str:
            for q in (
                "请记住一个词：蓝鲸。只回复「好的」。",
                "我刚才让你记住的词是什么？只回答那个词。",
            ):
                mk = c.mark()
                await c.send({"type": "message:send", "session_id": sid, "content": q})
                done = await c.wait(
                    lambda f: f.get("type") == "ai:done", 90, "流式回复完成", mk
                )
                content = done["data"].get("content", "")
                assert content.strip(), "真实模型回复为空"
                assert c.count("ai:chunk", mk) >= 2, "未观察到逐块流式输出"
                answers.append(content)
                chunk_counts.append(c.count("ai:chunk", mk))
            assert answers[0] != answers[1], "两轮回复完全相同，疑似未区分输入"
            return (
                f"连续 2 轮真实流式回复，块数={chunk_counts}，"
                f"长度={[len(a) for a in answers]}，内容不同"
            )

        await case("A02", "真实模型连接 / 流式输出 / 连续对话", t2)

        async def t3() -> str:
            info = build_context_check(sid)
            assert info["has_user_turns"] >= 2, "上下文未包含两轮用户输入"
            # 此时尚无中断，只验证历史注入与持久化，不验证打断标记
            rows = query(
                "SELECT role, COUNT(*) AS n FROM messages WHERE session_id = ? GROUP BY role",
                (sid,),
            )
            return (
                f"上下文注入 {info['messages_sent_to_model']} 条 messages，"
                f"含 {info['has_user_turns']} 条用户输入；DB 历史={rows}；"
                "注：语义记忆取决于模型本身，此处验证的是历史注入与持久化机制"
            )

        await case("A03", "上下文记忆（历史注入 + 持久化）", t3)

        interrupted_content = ""
        resume_since = 0

        async def t4() -> str:
            nonlocal interrupted_content, resume_since
            mk = c.mark()
            await c.send({
                "type": "message:send", "session_id": sid,
                "content": "请从一慢慢数到三十，每个数字之间用逗号隔开，不要停顿。",
            })
            # 等到至少 4 个真实流式块再插话
            loop = asyncio.get_running_loop()
            end = loop.time() + 90
            while c.count("ai:chunk", mk) < 4 and loop.time() < end:
                await asyncio.sleep(0.05)
            assert c.count("ai:chunk", mk) >= 4, "未等到足够的流式块，无法验证插话"
            resume_since = c.mark()  # 新回复的 ai:done 可能先于 t4 返回，需从此刻起等
            await c.send({
                "type": "message:send", "session_id": sid,
                "content": "停，改说一句：收到。",
            })
            intr = await c.wait(
                lambda f: f.get("type") == "ai:interrupted", 30, "旧回复被中断", mk
            )
            interrupted_content = intr["data"].get("content", "")
            assert interrupted_content.strip(), "被打断回复未保留已生成部分"
            row = query(
                "SELECT status, LENGTH(content) AS n FROM messages WHERE session_id = ? "
                "AND status = 'interrupted' ORDER BY id DESC LIMIT 1", (sid,)
            )
            assert row and row[0]["n"] > 0, "数据库中未找到 interrupted 记录"
            return (
                f"第 4 个流式块后插话，旧回复保留 {len(interrupted_content)} 字，"
                f"DB status={row[0]['status']}"
            )

        await case("A04", "用户插话中断 / 取消任务 / 保留已生成部分", t4)

        async def t5() -> str:
            done = await c.wait(
                lambda f: f.get("type") == "ai:done", 90, "中断后新回复完成", resume_since
            )
            content = done["data"].get("content", "")
            assert content.strip(), "中断后未产生新回复"
            info = build_context_check(sid)
            assert info["has_interrupted_marker"], "新一轮上下文未携带打断标记"
            rows = query(
                "SELECT status FROM messages WHERE session_id = ? ORDER BY id DESC LIMIT 1",
                (sid,),
            )
            assert rows and rows[0]["status"] == "complete", "新回复未正常定稿"
            return (
                f"新回复 {len(content)} 字、{done['data'].get('chunks', '?')} 块，"
                f"上下文含打断标记，DB 最新状态={rows[0]['status']}"
            )

        await case("A05", "中断后依据上下文继续生成", t5)
    finally:
        await c.close()

    return results


def main() -> int:
    parser = argparse.ArgumentParser(description="真实大模型 API 模式端到端验收")
    parser.add_argument("--url", default="http://127.0.0.1:8000")
    args = parser.parse_args()

    # 前置检查：绝不把 MOCK 下的结果说成真实 API 测试
    try:
        health = httpx.get(
            args.url.rstrip("/") + "/api/health", timeout=6, trust_env=False
        ).json()
    except Exception as exc:  # noqa: BLE001
        print(f"[REFUSE] 服务不可达（{type(exc).__name__}: {exc}）。"
              "请先启动服务，真实模型验收未执行。", flush=True)
        return 2
    if health.get("mode") != "api":
        print(
            f"[REFUSE] /api/health 返回 mode={health.get('mode')}，"
            f"mock_reason={health.get('mock_reason') or '未知'}。\n"
            "真实模型验收**未执行**：没有发起任何模型调用，也没有产生任何测试结果。\n"
            "请在 .env 填入真实密钥、保持 ALCHEMYST_MOCK=false，重启服务后再运行本脚本。",
            flush=True,
        )
        return 2

    print(f"[INFO] 已确认真实 API 模式，开始 5 项验收（目标 {args.url}）", flush=True)
    try:
        results = asyncio.run(run(args.url))
    except Exception as exc:  # noqa: BLE001
        print(f"[ERROR] 验收中断：{type(exc).__name__}: {exc}", flush=True)
        return 1

    passed = sum(1 for r in results if r["passed"])
    RESULT_PATH.write_text(
        json.dumps(
            {"mode": "api", "url": args.url, "passed": passed,
             "total": len(results), "cases": results},
            ensure_ascii=False, indent=2,
        ),
        encoding="utf-8",
    )
    print(f"===== 汇总：{passed}/{len(results)} 通过 =====", flush=True)
    print(f"真实结果已写入 {RESULT_PATH}", flush=True)
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
