"""error_injection_test.py — API 异常提示注入测试（本地假上游）

测试分层说明（**重要**）：
    本脚本属于「注入测试 / 模拟故障」层，**不是真实大模型 API 测试**，
    也不会向任何真实服务商端点发出请求、不产生任何费用。
    它启动一个本地 OpenAI 兼容假上游，让本项目**真实后端代码 + 真实
    openai SDK + 真实 WebSocket 链路**去调用它，验证各类上游故障时，
    服务端是否下发结构化、明确、脱敏的错误帧，以及已生成部分是否被保留。

    真实 API 的成功路径验收见 scripts/api_test.py。

覆盖故障：
    auth_401       API Key 无效
    balance_402    余额不足
    rate_429       限流
    server_500     上游 5xx
    non_stream     上游返回非 SSE（验证不会退化为「假流式」）
    empty_stream   流正常结束但无可见文本

运行：python scripts/error_injection_test.py
结果：docs/error_injection_results.json
安全：全程不读取、不打印、不记录真实密钥；子进程只使用一个占位假密钥。
"""
from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import subprocess
import sys
import threading
import time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import httpx
import websockets

ROOT = Path(__file__).resolve().parent.parent
PORT = 8766
TEST_DB = ROOT / "data" / "error_injection.db"
LOG_FILE = ROOT / "data" / "error_injection_server.log"
RESULT_PATH = ROOT / "docs" / "error_injection_results.json"
LAYER = "injected_fault_local_upstream"

# 由测试主流程切换；Handler 在线程里读取，GIL 下单次赋值足够
MODE: dict[str, str] = {"value": "ok_stream"}


def sse(chunks: list[str]) -> bytes:
    parts = []
    for text in chunks:
        obj = {
            "id": "inject-test",
            "object": "chat.completion.chunk",
            "created": 1,
            "model": "deepseek-chat",
            "choices": [{"index": 0, "delta": {"content": text}, "finish_reason": None}],
        }
        parts.append(f"data: {json.dumps(obj, ensure_ascii=False)}\n\n")
    parts.append("data: [DONE]\n\n")
    return "".join(parts).encode("utf-8")


ERRORS: dict[str, tuple[int, dict]] = {
    "auth_401": (401, {"error": {"message": "Invalid API key", "type": "authentication_error", "code": "invalid_api_key"}}),
    "balance_402": (402, {"error": {"message": "Insufficient Balance", "type": "insufficient_balance"}}),
    "rate_429": (429, {"error": {"message": "Rate limit reached", "type": "rate_limit_error"}}),
    "server_500": (500, {"error": {"message": "Internal Server Error", "type": "server_error"}}),
}

NON_STREAM_JSON = {
    "id": "inject-test",
    "object": "chat.completion",
    "created": 1,
    "model": "deepseek-chat",
    "choices": [{"index": 0, "message": {"role": "assistant", "content": "这不是流式响应"}, "finish_reason": "stop"}],
}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_args: Any) -> None:
        # 不打印请求行 / 请求头，避免任何凭据进入日志
        return

    def do_POST(self) -> None:  # noqa: N802
        length = int(self.headers.get("Content-Length", 0) or 0)
        if length:
            self.rfile.read(length)
        mode = MODE["value"]

        if mode == "drop":
            # 不发任何响应直接断连，模拟网络中断 / 连接被重置
            import socket
            try:
                self.connection.shutdown(socket.SHUT_RDWR)
            except Exception:
                pass
            try:
                self.connection.close()
            except Exception:
                pass
            return
        if mode == "ok_stream":
            body, code, ctype = sse(["你好", "，这是", "注入测试的", "正常问候。"]), 200, "text/event-stream"
        elif mode == "empty_stream":
            body, code, ctype = sse([]), 200, "text/event-stream"
        elif mode == "non_stream":
            body, code, ctype = json.dumps(NON_STREAM_JSON).encode("utf-8"), 200, "application/json"
        else:
            code, obj = ERRORS.get(mode, (500, {"error": {"message": "unknown mode"}}))
            body, ctype = json.dumps(obj).encode("utf-8"), "application/json"

        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_GET(self) -> None:  # noqa: N802
        body = json.dumps({"object": "list", "data": [{"id": "deepseek-chat", "object": "model"}]}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def start_fake_upstream() -> tuple[ThreadingHTTPServer, threading.Thread, int]:
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, thread, server.server_address[1]


def start_backend(upstream_port: int) -> tuple[subprocess.Popen, Any]:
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
        # 占位假密钥，只存在于子进程内存；不是任何真实凭据
        "AI_PROVIDER": "deepseek",
        "DEEPSEEK_API_KEY": "dummy-key-for-injection-test-only",
        "DEEPSEEK_API_BASE": f"http://127.0.0.1:{upstream_port}",
        "DEEPSEEK_MODEL": "deepseek-chat",
        "DEEPSEEK_MOCK": "false",
        "ZHIPUAI_API_KEY": "", "ZHIPU_API_KEY": "", "GLM_API_KEY": "", "BIGMODEL_API_KEY": "",
        "ZHIPU_MOCK": "false",
        "ALCHEMYST_MOCK": "false",
        "AI_MOCK": "false",
        "AI_API_KEY": "",
        "ALCHEMYST_API_KEY": "",
        "ALCHEMYST_DB_PATH": str(TEST_DB),
        "IDLE_TIMEOUT_SECONDS": "3600",  # 避免空闲主动询问干扰
        "AI_REQUEST_TIMEOUT_SECONDS": "15",
        "MOCK_CHUNK_DELAY": "0.01",
        # 本机常配系统代理，会把 127.0.0.1 的请求劫持成 502；
        # 注入测试只访问本地假上游，显式禁用代理，保证测的是本项目代码。
        "NO_PROXY": "127.0.0.1,localhost",
        "no_proxy": "127.0.0.1,localhost",
        "HTTP_PROXY": "", "http_proxy": "",
        "HTTPS_PROXY": "", "https_proxy": "",
    })
    log = open(LOG_FILE, "w", encoding="utf-8")
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "backend.main:app",
         "--host", "127.0.0.1", "--port", str(PORT), "--log-level", "warning"],
        cwd=str(ROOT), env=env, stdout=log, stderr=subprocess.STDOUT,
    )
    return proc, log


def wait_ready(base: str, timeout: float = 30) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with httpx.Client(timeout=2, trust_env=False) as c:
                r = c.get(base + "/api/health")
                if r.status_code == 200 and r.json().get("mode") == "api":
                    return r.json()
        except Exception:
            pass
        time.sleep(0.3)
    raise RuntimeError("测试后端未在规定时间内以 API 模式就绪")


async def recv_until(ws: Any, pred, timeout: float, label: str) -> tuple[dict, list[dict]]:
    loop = asyncio.get_running_loop()
    end = loop.time() + timeout
    frames: list[dict] = []
    while loop.time() < end:
        try:
            raw = await asyncio.wait_for(ws.recv(), max(0.05, end - loop.time()))
        except asyncio.TimeoutError:
            break
        f = json.loads(raw)
        frames.append(f)
        if pred(f):
            return f, frames
    raise AssertionError(
        f"等待超时（{timeout}s）{label}；最后帧类型={[x.get('type') for x in frames][-10:]}"
    )


def latest_message() -> dict:
    conn = sqlite3.connect(str(TEST_DB))
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute(
            "SELECT id, status, meta FROM messages ORDER BY id DESC LIMIT 1"
        ).fetchone()
        return dict(row) if row else {}
    finally:
        conn.close()


def run_cases() -> list[dict]:
    base = f"http://127.0.0.1:{PORT}"
    ws_url = f"ws://127.0.0.1:{PORT}/ws"
    cases: list[dict] = []

    spec = [
        ("auth_401", {"AI_AUTH_FAILED"}, "API Key 无效"),
        ("balance_402", {"AI_INSUFFICIENT_BALANCE"}, "账户余额不足"),
        ("rate_429", {"AI_RATE_LIMIT"}, "请求限流"),
        ("server_500", {"AI_UPSTREAM_5XX"}, "上游 5xx"),
        ("non_stream", {"AI_STREAM_UNSUPPORTED"}, "上游未返回 SSE"),
        ("empty_stream", {"AI_EMPTY_REPLY"}, "流无可见文本"),
        ("drop", {"AI_CONNECTION_FAILED", "AI_UPSTREAM_ERROR"}, "连接被重置"),
    ]

    async def main() -> None:
        async with websockets.connect(ws_url, proxy=None, open_timeout=10) as ws:
            hello, _ = await recv_until(ws, lambda f: f.get("type") == "hello", 10, "hello")
            assert hello["data"].get("mode") == "api", "后端未处于真实 API 模式"

            # 会话创建 + 切换会触发 AI 主动问候，让它先走一次正常 SSE
            MODE["value"] = "ok_stream"
            await ws.send(json.dumps({"type": "session:create", "title": "异常注入验收"}))
            created, _ = await recv_until(
                ws, lambda f: f.get("type") == "session:created", 10, "session:created"
            )
            sid = created["data"]["session"]["id"]
            await ws.send(json.dumps({"type": "session:switch", "session_id": sid}))
            await recv_until(ws, lambda f: f.get("type") == "ai:done", 30, "正常问候完成")

            for mode, expected_codes, label in spec:
                MODE["value"] = mode
                entry = {"mode": mode, "name": label, "passed": False}
                try:
                    await ws.send(json.dumps({
                        "type": "message:send", "session_id": sid,
                        "content": f"异常注入测试：{mode}",
                    }))
                    err, frames = await recv_until(
                        ws, lambda f: f.get("type") == "error", 30, f"{mode} 的错误帧"
                    )
                    d = err.get("data") or {}
                    code = d.get("code")
                    text_all = f"{d.get('message', '')}{d.get('hint', '')}"
                    assert code in expected_codes, \
                        f"错误码 {code} 不在期望集合 {expected_codes}；message={d.get('message')}"
                    assert str(d.get("message") or "").strip(), "缺少明确错误描述"
                    assert str(d.get("hint") or "").strip(), "缺少可执行的修复建议"
                    assert isinstance(d.get("partial_saved"), bool), "缺少 partial_saved"
                    assert d.get("message_id"), "缺少 message_id，前端无法标记失败气泡"
                    assert "sk-" not in text_all and "dummy-key" not in text_all, \
                        "错误文本疑似泄露密钥"
                    assert any(f.get("type") == "ai:interrupted" for f in frames), \
                        "未广播 ai:interrupted，已生成部分未收尾"
                    row = latest_message()
                    meta = json.loads(row.get("meta") or "{}")
                    assert row.get("status") == "interrupted", "失败消息未标记为 interrupted"
                    assert meta.get("error_code") == code, "数据库未记录错误码"
                    entry.update({
                        "passed": True,
                        "error_code": code,
                        "message_len": len(str(d.get("message"))),
                        "hint_len": len(str(d.get("hint"))),
                        "partial_saved": d.get("partial_saved"),
                        "db_status": row.get("status"),
                        "db_error_code": meta.get("error_code"),
                        "detail": "error 帧含明确描述/修复建议/错误码，已生成部分收尾且错误码落库",
                    })
                    print(f"[PASS] {mode:14s} -> {code} | {label}", flush=True)
                except Exception as exc:  # noqa: BLE001
                    entry["detail"] = f"{type(exc).__name__}: {exc}"
                    print(f"[FAIL] {mode:14s} -> {type(exc).__name__}: {exc}", flush=True)
                cases.append(entry)

    asyncio.run(main())
    return cases


def main() -> int:
    server = thread = proc = log = None
    cases: list[dict] = []
    error = ""
    try:
        server, thread, upstream_port = start_fake_upstream()
        print(f"[INFO] 本地假上游已启动 127.0.0.1:{upstream_port}（回环地址，非任何真实服务商）", flush=True)
        proc, log = start_backend(upstream_port)
        health = wait_ready(f"http://127.0.0.1:{PORT}")
        print(f"[INFO] 测试后端已就绪：mode={health.get('mode')}, "
              f"provider={health.get('provider')}, model={health.get('configured_model')}", flush=True)
        cases = run_cases()
    except Exception as exc:  # noqa: BLE001
        error = f"{type(exc).__name__}: {exc}"
        print(f"[ERROR] 注入测试未能完成：{error}", flush=True)
    finally:
        if proc is not None:
            try:
                proc.terminate()
                proc.wait(timeout=10)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass
        if log is not None:
            try:
                log.close()
            except Exception:
                pass
        if server is not None:
            server.shutdown()
            server.server_close()
        if thread is not None:
            thread.join(timeout=3)

    passed = sum(1 for c in cases if c["passed"])
    RESULT_PATH.write_text(
        json.dumps(
            {
                "layer": LAYER,
                "status": "EXECUTED" if cases else "ERROR",
                "real_api_called": False,
                "upstream": "本地 ThreadingHTTPServer 假上游（注入故障）",
                "note": "本结果是注入测试，不能替代真实大模型 API 成功路径验收；"
                        "真实测试见 docs/api_test_results.json",
                "passed": passed, "total": len(cases),
                "error": error,
                "generated_at": datetime.now().isoformat(timespec="seconds"),
                "cases": cases,
            },
            ensure_ascii=False, indent=2,
        ),
        encoding="utf-8",
    )
    print(f"===== 汇总：{passed}/{len(cases)} 通过（注入测试层）=====", flush=True)
    print(f"结果已写入 {RESULT_PATH}", flush=True)
    return 0 if cases and passed == len(cases) else 1


if __name__ == "__main__":
    sys.exit(main())
