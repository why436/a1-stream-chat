"""api_test.py — 真实大模型 API 模式端到端验收（A1 第 1~7 项）

前置条件（缺一即**拒绝执行**，绝不伪造结果）：
  1. 项目根 .env 由本人填入真实服务商 API Key，且各 *_MOCK 开关为 false；
  2. 服务已重启：GET /api/health 返回 mode=api。

运行：python scripts/api_test.py [--url http://127.0.0.1:8000]

覆盖用例：
  A00 配置正确 + 模型真实可用（GET /api/models 真实查询上游）
  A01 真实模型连接与密钥不下发
  A02 真实流式输出（逐块到达，非一次性）
  A03 不同输入产生不同动态回复（且不是模拟占位文本）
  A04 连续多轮上下文 / 语义记忆
  A05 用户插话中断 / 取消任务 / 保留已生成部分 / 旧任务不再发送
  A06 中断后依据历史 + 打断位置 + 新输入继续生成
  A07 刷新页面（重连）后历史记录保留
  ※ 第 8 项「API 异常明确提示」由 scripts/error_injection_test.py 独立验证

安全约定：本脚本**不读取、不显示、不打印、不记录、不上传 API Key**。
只通过 HTTP 健康检查与 WebSocket 帧观察行为；结果 JSON 只保存布尔值、
长度、块数与状态，不保存回复全文，也不保存任何环境变量。

测试分层：本脚本属于「真实大模型 API 测试」层（服务商由 /api/health 的
provider 决定）。未执行时结果文件 status=REFUSED，不会被标记为通过。
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sqlite3
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Callable

import httpx
import websockets

ROOT = Path(__file__).resolve().parent.parent
# 从 scripts/ 直接执行时 sys.path[0] 是 scripts/，需显式加入项目根才能 import backend
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
DB_PATH = ROOT / "data" / "chat.db"
RESULT_PATH = ROOT / "docs" / "api_test_results.json"
LAYER = "real_api"
EXPECTED_BASES = {
    "deepseek": "https://api.deepseek.com",
    "zhipu": "https://open.bigmodel.cn/api/paas/v4",
}


class Client:
    """后台收帧 + 按条件等待，索引 mark 避免重复消费同一帧。"""

    def __init__(self, ws: Any) -> None:
        self.ws = ws
        self.frames: list[dict[str, Any]] = []
        self._reader = asyncio.create_task(self._read())

    async def _read(self) -> None:
        loop = asyncio.get_running_loop()
        try:
            async for raw in self.ws:
                frame = json.loads(raw)
                frame["_recv_at"] = loop.time()  # 用于验证「逐块到达」的时间差
                self.frames.append(frame)
        except Exception:  # 连接关闭 / 上游异常由 wait 的断言如实暴露
            pass

    def mark(self) -> int:
        return len(self.frames)

    async def send(self, frame: dict[str, Any]) -> None:
        await self.ws.send(json.dumps(frame, ensure_ascii=False))

    async def wait(
        self, pred: Callable[[dict], bool], timeout: float, label: str, since: int = 0
    ) -> dict:
        loop = asyncio.get_running_loop()
        end = loop.time() + timeout
        while loop.time() < end:
            for f in self.frames[since:]:
                if f.get("type") == "error":
                    d = f.get("data") or {}
                    raise AssertionError(
                        f"服务端返回错误帧 [{d.get('code')}]: {d.get('message')} / {d.get('hint')}"
                    )
                if pred(f):
                    return f
            await asyncio.sleep(0.05)
        raise AssertionError(f"等待超时（{timeout}s）：{label}")

    def count(self, frame_type: str, since: int = 0) -> int:
        return sum(1 for f in self.frames[since:] if f.get("type") == frame_type)

    def chunks_of(self, message_id: int, since: int = 0) -> list[dict]:
        return [
            f for f in self.frames[since:]
            if f.get("type") == "ai:chunk"
            and (f.get("data") or {}).get("message_id") == message_id
        ]

    async def close(self) -> None:
        try:
            await self.ws.close()
        except Exception:
            pass
        self._reader.cancel()
        try:
            await self._reader
        except BaseException:
            pass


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


async def run(base: str, health: dict, model_check: dict) -> list[dict]:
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

    async def new_client() -> Client:
        return Client(await websockets.connect(ws_url, proxy=None, open_timeout=10))

    c = await new_client()
    sid = ""
    answers: list[str] = []
    old_mid = 0
    interrupted_mark = 0

    try:
        m0 = c.mark()
        hello = await c.wait(lambda f: f.get("type") == "hello", 10, "hello")

        # ---------- A00 配置正确 + 模型真实可用 ----------
        async def a00() -> str:
            assert health.get("mode") == "api", f"mode={health.get('mode')}"
            provider = health.get("provider")
            assert provider in EXPECTED_BASES, f"未识别的服务商 provider={provider}"
            assert health.get("configured_model"), "缺少 configured_model"
            assert str(health.get("api_base", "")).startswith(EXPECTED_BASES[provider]), \
                f"api_base 与服务商预设不匹配：{health.get('api_base')}"
            assert not any("key" in str(k).lower() for k in health), "health 含密钥类字段"
            assert model_check.get("checked") is True, \
                f"/api/models 未能查询上游：{model_check.get('error') or model_check.get('reason')}"
            assert model_check.get("available") is True, (
                f"配置的模型 {model_check.get('configured_model')} 不在上游可用列表中。"
                f"{model_check.get('hint') or ''} 可用模型：{model_check.get('models')}"
            )
            return (
                f"mode=api, provider={provider}, model={health.get('configured_model')}, "
                f"base={health.get('api_base')}；/api/models 真实查询确认模型可用，"
                f"上游共 {len(model_check.get('models', []))} 个模型"
            )

        await case("A00", "配置正确 + 模型真实可用", a00)

        # ---------- A01 真实模型连接与密钥不下发 ----------
        async def a01() -> str:
            d = hello["data"]
            assert d.get("mode") == "api", f"hello.mode={d.get('mode')}"
            assert not any("key" in str(k).lower() for k in d), "hello 帧不得包含密钥字段"
            assert d.get("mock_reason", "") == "", "真实模式下 mock_reason 应为空"
            return f"hello.mode=api, provider={d.get('provider')}, model={d.get('model')}；未下发任何密钥字段"

        await case("A01", "真实模型连接与密钥不下发", a01)

        # 新建会话会触发一次 AI 主动问候（真实调用，可能产生费用）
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
        await c.wait(lambda f: f.get("type") == "ai:done", 120, "真实模型主动问候完成", m0)

        # ---------- A02 真实流式输出（逐块到达） ----------
        async def a02() -> str:
            mk = c.mark()
            await c.send({
                "type": "message:send", "session_id": sid,
                "content": "用两句话解释什么是 WebSocket，不要使用 Markdown。",
            })
            first = await c.wait(
                lambda f: f.get("type") == "ai:chunk", 120, "首个真实流式块", mk
            )
            mid = first["data"]["message_id"]
            done = await c.wait(
                lambda f: f.get("type") == "ai:done" and f["data"].get("message_id") == mid,
                120, "流式回复完成", mk,
            )
            chunks = c.chunks_of(mid, mk)
            joined = "".join(x["data"]["delta"] for x in chunks)
            assert len(chunks) >= 2, f"只收到 {len(chunks)} 个流式块，疑似一次性返回"
            assert joined == done["data"]["content"], "逐块拼接与最终定稿不一致"
            span = chunks[-1]["_recv_at"] - chunks[0]["_recv_at"]
            assert span > 0.05, f"块到达时间间隔过短（{span:.3f}s），疑似假流式"
            answers.append(done["data"]["content"])
            return (
                f"真实 SSE 逐块：{len(chunks)} 块 / {len(joined)} 字 / "
                f"首末块间隔 {span:.2f}s，拼接与定稿一致"
            )

        await case("A02", "真实流式输出（逐块到达，非一次性）", a02)

        # ---------- A03 不同输入 → 不同动态回复 ----------
        async def a03() -> str:
            questions = (
                "今天天气这个话题，用一句中文说说你的看法。",
                "用一句话解释 SQLite 的 WAL 模式。",
                "请用一句话讲一个关于蓝鲸的冷知识。",
            )
            newly: list[str] = []
            for q in questions:
                mk = c.mark()
                await c.send({"type": "message:send", "session_id": sid, "content": q})
                done = await c.wait(
                    lambda f: f.get("type") == "ai:done", 120, "不同输入的回复", mk
                )
                content = done["data"].get("content", "")
                assert content.strip(), "真实模型回复为空"
                assert "本地模拟" not in content and "未调用真实模型" not in content, \
                    "真实模式下混入了模拟占位文本"
                assert c.chunks_of(done["data"]["message_id"], mk), "未观察到流式块"
                newly.append(content)
            assert len(set(newly)) == 3, "三条不同输入得到相同回复，疑似动态生成失效"
            answers.extend(newly)
            return (
                f"3 条不同主题输入 → 3 条互不相同回复，长度={[len(x) for x in newly]}，"
                "且均非模拟占位文本"
            )

        await case("A03", "不同输入产生不同的动态真实回复", a03)

        # ---------- A04 连续多轮上下文 / 语义记忆 ----------
        async def a04() -> str:
            mk = c.mark()
            await c.send({
                "type": "message:send", "session_id": sid,
                "content": "请记住一个词：蓝鲸。这一轮只回复「好的」。",
            })
            await c.wait(lambda f: f.get("type") == "ai:done", 120, "记忆轮回复", mk)
            mk2 = c.mark()
            await c.send({
                "type": "message:send", "session_id": sid,
                "content": "我刚才让你记住的词是什么？只回答那个词。",
            })
            done = await c.wait(
                lambda f: f.get("type") == "ai:done", 120, "追问轮回复", mk2
            )
            recalled = done["data"].get("content", "")
            info = build_context_check(sid)
            assert info["has_user_turns"] >= 4, \
                f"上下文只含 {info['has_user_turns']} 条用户输入，历史注入不足"
            assert info["messages_sent_to_model"] >= info["has_user_turns"] + 1, \
                "build_messages 未把历史注入模型"
            remembered = "蓝鲸" in recalled
            assert remembered, (
                "模型未回忆出上一轮的词（语义记忆取决于模型本身）；"
                f"该轮回复长度={len(recalled)}，前 30 字={recalled[:30]!r}"
            )
            return (
                f"连续两轮上下文注入 {info['messages_sent_to_model']} 条 messages，"
                f"含 {info['has_user_turns']} 条用户输入；模型正确回忆「蓝鲸」"
            )

        await case("A04", "连续多轮上下文与语义记忆", a04)

        # ---------- A05 用户插话中断 / 取消 / 保留 / 旧任务不再发送 ----------
        async def a05() -> str:
            nonlocal old_mid, interrupted_mark
            mk = c.mark()
            await c.send({
                "type": "message:send", "session_id": sid,
                "content": "请从一慢慢数到三十，每个数字之间用逗号隔开，不要停顿，不要解释。",
            })
            first = await c.wait(
                lambda f: f.get("type") == "ai:chunk", 120, "旧回复首个块", mk
            )
            old_mid = first["data"]["message_id"]
            loop = asyncio.get_running_loop()
            end = loop.time() + 120
            while len(c.chunks_of(old_mid, mk)) < 4 and loop.time() < end:
                await asyncio.sleep(0.05)
            assert len(c.chunks_of(old_mid, mk)) >= 4, "未等到足够的真实流式块，无法验证插话"
            interrupted_mark = c.mark()
            await c.send({
                "type": "message:send", "session_id": sid,
                "content": "停，改说一句：收到。",
            })
            intr = await c.wait(
                lambda f: f.get("type") == "ai:interrupted" and f["data"].get("message_id") == old_mid,
                40, "旧回复被中断", interrupted_mark,
            )
            partial = intr["data"].get("content", "")
            assert partial.strip(), "被打断回复未保留已生成部分"
            row = query(
                "SELECT status, LENGTH(content) AS n FROM messages WHERE session_id = ? "
                "AND status = 'interrupted' AND id = ?", (sid, old_mid)
            )
            assert row and row[0]["n"] > 0, "数据库未找到 interrupted 记录"
            # 关键：以「服务端确认取消」的 ai:interrupted 帧为分界线。
            # 从发出插话到服务端处理取消之间存在网络与调度延迟，此前的块属于正常在途内容，
            # 只有中断帧之后仍出现旧 message_id 的 ai:chunk 才是真正的过期块。
            after_cancel = c.mark()
            await asyncio.sleep(2.0)
            stale = c.chunks_of(old_mid, after_cancel)
            assert not stale, f"服务端确认取消后旧任务仍广播了 {len(stale)} 个过期块"
            return (
                f"第 4 个真实流式块后插话：旧任务取消、保留 {len(partial)} 字、"
                f"DB status={row[0]['status']}；取消确认后 2s 内旧任务 0 个过期块"
            )

        await case("A05", "插话中断 / 取消任务 / 保留已生成部分 / 无过期块", a05)

        # ---------- A06 中断后依据上下文继续生成 ----------
        async def a06() -> str:
            done = await c.wait(
                lambda f: f.get("type") == "ai:done" and f["data"].get("message_id") != old_mid,
                120, "中断后新回复完成", interrupted_mark,
            )
            content = done["data"].get("content", "")
            assert content.strip(), "中断后未产生新回复"
            assert "本地模拟" not in content, "新回复混入了模拟文本"
            info = build_context_check(sid)
            assert info["has_interrupted_marker"], "新一轮上下文未携带打断标记"
            rows = query(
                "SELECT status FROM messages WHERE session_id = ? ORDER BY id DESC LIMIT 1",
                (sid,),
            )
            assert rows and rows[0]["status"] == "complete", "新回复未正常定稿"
            return (
                f"新回复 {len(content)} 字 / {done['data'].get('chunks', '?')} 块；"
                f"上下文含打断标记，DB 最新状态={rows[0]['status']}"
            )

        await case("A06", "中断后依据历史 + 打断位置 + 新输入继续生成", a06)

        # ---------- A07 刷新页面（重连）后历史保留 ----------
        async def a07() -> str:
            before = query(
                "SELECT id, role, status FROM messages WHERE session_id = ? ORDER BY id", (sid,)
            )
            assert any(r["status"] == "interrupted" for r in before), "刷新前应有 interrupted 记录"
            await c.close()
            c2 = await new_client()
            try:
                mk = c2.mark()
                await c2.send({"type": "session:switch", "session_id": sid})
                hist = await c2.wait(
                    lambda f: f.get("type") == "history" and f["data"].get("session_id") == sid,
                    20, "重连后的 history", mk,
                )
                restored = hist["data"].get("messages", [])
                assert len(restored) == len(before), \
                    f"重连后消息数 {len(restored)} != {len(before)}"
                assert [m["id"] for m in restored] == [r["id"] for r in before], "消息顺序不一致"
                assert any(m.get("status") == "interrupted" for m in restored), "中断标记未持久化"
            finally:
                await c2.close()
            return (
                f"关闭 WS 并重新连接后恢复 {len(before)} 条消息，id 顺序一致，"
                "含 interrupted 标记（等价于刷新页面）"
            )

        await case("A07", "刷新页面 / 重连后历史记录保留", a07)
    finally:
        await c.close()

    return results


def main() -> int:
    parser = argparse.ArgumentParser(description="真实大模型 API 模式端到端验收")
    parser.add_argument("--url", default="http://127.0.0.1:8000")
    args = parser.parse_args()

    # 前置检查：绝不把 MOCK 下的结果说成真实 API 测试
    try:
        with httpx.Client(timeout=8, trust_env=False) as http:
            health = http.get(args.url.rstrip("/") + "/api/health").json()
            model_check = http.get(args.url.rstrip("/") + "/api/models", timeout=90).json()
    except Exception as exc:  # noqa: BLE001
        msg = f"服务不可达（{type(exc).__name__}: {exc}）。请先启动服务，真实模型验收未执行。"
        print(f"[REFUSE] {msg}", flush=True)
        RESULT_PATH.write_text(
            json.dumps({"layer": LAYER, "status": "REFUSED", "reason": msg,
                        "generated_at": datetime.now().isoformat(timespec="seconds"),
                        "cases": []}, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        return 2
    if health.get("mode") != "api":
        msg = (
            f"/api/health 返回 mode={health.get('mode')}，"
            f"mock_reason={health.get('mock_reason') or '未知'}。"
            "真实模型验收未执行：没有发起任何模型调用，也没有产生任何测试结果。"
        )
        print(f"[REFUSE] {msg}\n请在 VS Code 打开 .env，把所用服务商的 Key 填到 "
              "ZHIPUAI_API_KEY= 或 DEEPSEEK_API_KEY= 后面（与 AI_PROVIDER 对应），"
              "保持各 *_MOCK=false，重启服务后再运行本脚本。", flush=True)
        RESULT_PATH.write_text(
            json.dumps({"layer": LAYER, "status": "REFUSED", "reason": msg,
                        "health_mode": health.get("mode"),
                        "mock_reason": health.get("mock_reason"),
                        "generated_at": datetime.now().isoformat(timespec="seconds"),
                        "cases": []}, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        return 2

    print(f"[INFO] 已确认真实 API 模式，开始 8 项验收（目标 {args.url}）", flush=True)
    started = time.time()
    try:
        results = asyncio.run(run(args.url, health, model_check))
    except Exception as exc:  # noqa: BLE001
        print(f"[ERROR] 验收中断：{type(exc).__name__}: {exc}", flush=True)
        RESULT_PATH.write_text(
            json.dumps({"layer": LAYER, "status": "ERROR", "reason": str(exc),
                        "generated_at": datetime.now().isoformat(timespec="seconds"),
                        "cases": []}, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        return 1

    passed = sum(1 for r in results if r["passed"])
    RESULT_PATH.write_text(
        json.dumps(
            {"layer": LAYER, "status": "EXECUTED", "url": args.url,
             "configured_model": health.get("configured_model"),
             "model_check": {k: v for k, v in model_check.items() if k != "models"},
             "model_count": len(model_check.get("models", [])),
             "passed": passed, "total": len(results),
             "elapsed_seconds": round(time.time() - started, 1),
             "generated_at": datetime.now().isoformat(timespec="seconds"),
             "note": "第 8 项 API 异常提示由 scripts/error_injection_test.py 独立验证",
             "cases": results},
            ensure_ascii=False, indent=2,
        ),
        encoding="utf-8",
    )
    print(f"===== 汇总：{passed}/{len(results)} 通过 =====", flush=True)
    print(f"真实结果已写入 {RESULT_PATH}", flush=True)
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
