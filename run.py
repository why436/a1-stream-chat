"""run.py — Windows / VS Code 一键启动脚本（读取 .env 中的 HOST / PORT）。

用法：在项目根目录执行 `python run.py`，然后浏览器打开 http://127.0.0.1:8000
等价命令：`python -m uvicorn backend.main:app --host 127.0.0.1 --port 8000`
"""
from __future__ import annotations

import os
from pathlib import Path

import uvicorn
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent
load_dotenv(ROOT / ".env")

if __name__ == "__main__":
    uvicorn.run(
        "backend.main:app",
        host=os.getenv("HOST", "127.0.0.1"),
        port=int(os.getenv("PORT", "8000")),
        reload=False,
        log_level="info",
    )
