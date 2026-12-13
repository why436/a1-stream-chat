"""生成真实运行演示 GIF（逐帧截取真实浏览器中的真实页面，不使用任何绘制/伪造手段）。

前置条件：
  1. 服务已启动：python run.py
  2. 本机装有 Microsoft Edge
  3. 额外依赖（仅录制动图需要，项目运行不需要）：pip install playwright pillow

输出：
  docs/demo.gif            可直接嵌入 README 的循环动图
  docs/demo_evidence.json  录制期间真实收到的 WebSocket 帧统计
"""
from __future__ import annotations

import argparse
import io
import json
from datetime import datetime
from pathlib import Path

from PIL import Image
from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parent.parent
OUT_GIF = ROOT / "docs" / "demo.gif"
OUT_EVIDENCE = ROOT / "docs" / "demo_evidence.json"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="http://127.0.0.1:8000")
    ap.add_argument("--width", type=int, default=960)
    ap.add_argument("--height", type=int, default=620)
    ap.add_argument("--frame-ms", type=int, default=150)
    args = ap.parse_args()

    frames: list[Image.Image] = []
    phase_timeline: list[dict] = []
    ws_payloads: list[str] = []

    with sync_playwright() as pw:
        browser = pw.chromium.launch(channel="msedge", headless=True)
        page = browser.new_page(
            viewport={"width": args.width, "height": args.height},
            device_scale_factor=1,
        )

        def on_websocket(ws) -> None:
            ws.on(
                "framereceived",
                lambda payload: ws_payloads.append(
                    payload if isinstance(payload, str) else ""
                ),
            )

        page.on("websocket", on_websocket)
        page.goto(args.url, wait_until="domcontentloaded", timeout=20000)
        page.wait_for_function(
            "() => document.querySelector('#conn-text')?.textContent === '已连接'",
            timeout=20000,
        )
        page.wait_for_function(
            "() => document.querySelectorAll('#messages .bubble').length >= 1",
            timeout=20000,
        )

        def shoot(phase: str, count: int, delay_ms: int = 130) -> None:
            start = len(frames)
            for _ in range(count):
                raw = page.screenshot(type="png")
                frames.append(Image.open(io.BytesIO(raw)).convert("RGB"))
                page.wait_for_timeout(delay_ms)
            phase_timeline.append(
                {
                    "phase": phase,
                    "frames": len(frames) - start,
                    "status": page.locator("#ai-status-text").inner_text(),
                }
            )

        # A. AI 主动发起对话 + 逐块流式输出
        shoot("01_ai_proactive_streaming", 10)

        # B. 用户发送消息后的流式回复
        page.fill("#input", "讲讲 WebSocket 的双向通信")
        page.click("#send-btn")
        shoot("02_user_message_streaming", 9)

        # C. 回复进行中插话：旧回复被取消并保留，新回复接续
        page.fill("#input", "等一下，换个话题：说说 SQLite 持久化")
        page.click("#send-btn")
        shoot("03_barge_in_interrupt", 11)

        # D. 深色模式
        page.click("#theme-btn")
        page.wait_for_timeout(250)
        shoot("04_dark_mode", 3)

        # E. 新建会话 / 多会话切换
        page.click("#new-session-btn")
        page.wait_for_timeout(400)
        shoot("05_new_session", 5)
        items = page.locator("#session-list [role='listitem']")
        if items.count() >= 2:
            items.nth(1).click()
            page.wait_for_timeout(350)
            shoot("06_switch_session", 3)

        browser.close()

    if not frames:
        raise RuntimeError("没有截到任何帧，演示录制失败（不会生成伪造动图）")

    # 统一调色板，避免逐帧色偏；保持原始截图内容，只做量化压缩
    target_w = 900
    if frames[0].width != target_w:
        ratio = target_w / frames[0].width
        frames = [
            f.resize((target_w, int(f.height * ratio)), Image.Resampling.LANCZOS)
            for f in frames
        ]
    master = frames[0].quantize(colors=128, method=Image.Quantize.MEDIANCUT)
    quantized = [
        f.quantize(palette=master, dither=Image.Dither.NONE) for f in frames
    ]
    quantized[0].save(
        OUT_GIF,
        save_all=True,
        append_images=quantized[1:],
        duration=args.frame_ms,
        loop=0,
        optimize=True,
        disposal=2,
    )

    chunk_frames = sum(1 for p in ws_payloads if '"ai:chunk"' in p)
    with Image.open(OUT_GIF) as gif_check:
        gif_frames = gif_check.n_frames  # optimize=True 会合并连续相同帧
    evidence = {
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "page_url": args.url,
        "renderer": "Microsoft Edge (headless, Playwright)",
        "capture_method": "逐帧 page.screenshot() 真实页面，未绘制或合成任何界面元素",
        "captured_frames": len(frames),
        "gif_frames": gif_frames,
        "frame_duration_ms": args.frame_ms,
        "ws_frames_received": len(ws_payloads),
        "ws_ai_chunk_frames": chunk_frames,
        "phases": phase_timeline,
        "gif_bytes": OUT_GIF.stat().st_size,
    }
    OUT_EVIDENCE.write_text(
        json.dumps(evidence, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(json.dumps(evidence, ensure_ascii=False, indent=2))
    print(f"GIF -> {OUT_GIF}")


if __name__ == "__main__":
    main()
