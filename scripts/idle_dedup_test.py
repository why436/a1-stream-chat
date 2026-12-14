#!/usr/bin/env python3
"""空闲主动询问「复述上一条回复」回归测试。

缺陷背景（v2.7.0 及之前）：build_messages() 只在历史里完全没有 user 消息时
才补协议级触发消息。idle 触发时历史里已有用户消息，发给模型的 messages 便以
「上一条 assistant 完整回复」结尾，模型把该回复续写 / 复述了一遍，界面上
表现为同一段话重复两个气泡（真实截图：87 块食谱 → 87 块同一食谱）。

两层验证，互不混称：
  S1 结构断言（离线，无需密钥 / 无需服务）：greeting / idle 的 messages 末尾
     必须是明确禁止复述的协议级 user 消息；user 触发保持原有历史结构。
  S2 端到端（--live，需服务已在 BASE 运行）：真实发问 → 回复定稿 → 静默等待
     idle 触发，断言 idle 询问与上一条回复的文本相似度 < 0.6。

CI 无密钥、不等待长空闲周期，只跑 S1；S2 在真实服务的本机执行。
结果写入 docs/idle_dedup_results.json。
"""
from __future__ import annotations

import argparse
import asyncio
import difflib
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

RESULTS_JSON = ROOT / "docs" / "idle_dedup_results.json"
BASE = "http://127.0.0.1:8000"
WS_URL = "ws://127.0.0.1:8000/ws"

HISTORY = [
    {"role": "user", "content": "给我一份夜宵食谱"},
    {"role": "ai", "content": "给你推荐个芝士煎蛋泡面，做法超快！", "status": "complete"},
]


def structure_checks() -> list[dict]:
    from backend.ai_service import AIService, ReplyContext

    ai = AIService()
    out: list[dict] = []

    def record(cid: str, name: str, fn) -> None:
        started = time.monotonic()
        try:
            detail = fn()
            out.append({"id": cid, "name": name, "passed": True, "detail": detail,
                        "elapsed_ms": int((time.monotonic() - started) * 1000)})
            print(f"[PASS] {cid} {name} -> {detail}", flush=True)
        except Exception as exc:  # noqa: BLE001
            out.append({"id": cid, "name": name, "passed": False,
                        "detail": f"{type(exc).__name__}: {exc}",
                        "elapsed_ms": int((time.monotonic() - started) * 1000)})
            print(f"[FAIL] {cid} {name} -> {type(exc).__name__}: {exc}", flush=True)

    def s1():
        m = ai.build_messages(ReplyContext(history=HISTORY, trigger="idle"))
        assert m[-1]["role"] == "user", "idle 的 messages 末尾必须是 user 请求"
        assert "严禁重复" in m[-1]["content"], "协议级消息必须明确禁止复述"
        assert m[-2]["role"] == "assistant", "历史应保留上一条 assistant 回复"
        return f"roles={[x['role'] for x in m]}，末尾为禁止复述的协议级 user 消息"

    def s2():
        m = ai.build_messages(ReplyContext(history=[], trigger="greeting"))
        assert m[-1]["role"] == "user" and "主动开口" in m[-1]["content"]
        return "greeting 末尾为主动开口的协议级 user 消息"

    def s3():
        m = ai.build_messages(ReplyContext(history=HISTORY, trigger="user",
                                           user_text="换个做法"))
        assert [x["role"] for x in m] == ["system", "user", "assistant"]
        assert "严禁重复" not in m[0]["content"]
        return "user 触发结构未变（system + 历史），不注入协议级消息"

    record("S1", "idle 末尾追加禁止复述的协议级 user 消息", s1)
    record("S2", "greeting 末尾追加协议级 user 消息", s2)
    record("S3", "user 触发的历史结构保持不变", s3)
    return out


async def live_check(idle_timeout_hint: float) -> list[dict]:
    """真实服务端到端：用户提问 → 定稿 → 静默触发 idle → 比较文本。"""
    import websockets

    out: list[dict] = []
    async with websockets.connect(WS_URL, max_size=None) as ws:
        frames: list[dict] = []

        async def wait(pred, sec: float, label: str, min_seq: int = 0):
            end = asyncio.get_event_loop().time() + sec
            while asyncio.get_event_loop().time() < end:
                try:
                    msg = await asyncio.wait_for(ws.recv(), timeout=2)
                except asyncio.TimeoutError:
                    continue
                d = json.loads(msg)
                frames.append(d)
                if len(frames) > min_seq and pred(d):
                    return d
            raise AssertionError(f"等待超时：{label}")

        started = time.monotonic()
        try:
            hello = await wait(lambda d: d.get("type") == "hello", 8, "hello")
            idle_timeout = float(hello["data"].get("idle_timeout", idle_timeout_hint))
            await ws.send(json.dumps({"type": "session:create", "title": "空闲复述回归验收"}))
            created = await wait(lambda d: d.get("type") == "session:created", 8, "created")
            sid = created["data"]["session"]["id"]
            await ws.send(json.dumps({"type": "session:switch", "session_id": sid}))
            await wait(lambda d: d.get("type") == "history", 8, "history")
            greet = await wait(
                lambda d: d.get("type") == "ai:proactive" and d["data"].get("trigger") == "greeting",
                40, "greeting proactive",
            )
            greet_mid = greet["data"]["message_id"]
            await wait(
                lambda d: d.get("type") == "ai:done" and d["data"].get("message_id") == greet_mid,
                120, "greeting done",
            )
            mark = len(frames)
            await ws.send(json.dumps({"type": "message:send", "session_id": sid,
                                      "content": "给我一份夜宵食谱"}))
            done1 = await wait(
                lambda d: d.get("type") == "ai:done" and d["data"].get("message_id") != greet_mid,
                150, "用户回复定稿", mark,
            )
            t1 = done1["data"].get("content", "")
            mark = len(frames)
            pro = await wait(
                lambda d: d.get("type") == "ai:proactive" and d["data"].get("trigger") == "idle",
                idle_timeout + 60, "idle 主动询问", mark,
            )
            mid = pro["data"]["message_id"]
            done2 = await wait(
                lambda d: d.get("type") == "ai:done" and d["data"].get("message_id") == mid,
                150, "idle 询问定稿", mark,
            )
            t2 = done2["data"].get("content", "")
            ratio = difflib.SequenceMatcher(None, t1, t2).ratio()
            assert t1 and t2, "两段文本不能为空"
            assert ratio < 0.6, f"idle 询问复述了上一条回复（相似度 {ratio:.3f}）"
            assert len(t2) < len(t1) * 0.8 or ratio < 0.3, "idle 询问不应是长篇复述"
            detail = (f"用户回复 {len(t1)} 字 / idle 询问 {len(t2)} 字，"
                      f"相似度 {ratio:.3f}；idle={t2[:40]}")
            out.append({"id": "L1", "name": "真实服务 idle 询问不复述上一条回复",
                        "passed": True, "detail": detail,
                        "elapsed_ms": int((time.monotonic() - started) * 1000)})
            print(f"[PASS] L1 真实服务 idle 询问不复述上一条回复 -> {detail}", flush=True)
        except Exception as exc:  # noqa: BLE001
            out.append({"id": "L1", "name": "真实服务 idle 询问不复述上一条回复",
                        "passed": False, "detail": f"{type(exc).__name__}: {exc}",
                        "elapsed_ms": int((time.monotonic() - started) * 1000)})
            print(f"[FAIL] L1 真实服务 idle 询问不复述上一条回复 -> {type(exc).__name__}: {exc}",
                  flush=True)
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--live", action="store_true", help="额外跑真实服务端到端 idle 场景")
    ap.add_argument("--idle-timeout", type=float, default=12.0)
    args = ap.parse_args()

    results = structure_checks()
    live: list[dict] = []
    if args.live:
        live = asyncio.run(live_check(args.idle_timeout))
    all_results = results + live
    passed = sum(1 for r in all_results if r["passed"])
    payload = {
        "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
        "focus": "空闲主动询问复述上一条回复（重复气泡）缺陷回归",
        "layers": {
            "structure": "离线结构断言，不需要密钥与服务（CI 执行此层）",
            "live": ("真实服务端到端 idle 场景，本机执行" if args.live else "未执行（未传 --live）"),
        },
        "total": len(all_results),
        "passed": passed,
        "failed": len(all_results) - passed,
        "results": all_results,
    }
    RESULTS_JSON.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n===== 汇总：{passed}/{len(all_results)} 通过 =====", flush=True)
    print(f"真实结果已写入 {RESULTS_JSON}", flush=True)
    return 0 if passed == len(all_results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
