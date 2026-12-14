"""main.py — FastAPI 应用入口

职责（刻意保持单薄，便于讲解）：
1. 创建 app 与 lifespan：启动时建表/自检/启动空闲监控，关闭时取消任务/关连接。
2. 暴露 /ws（WebSocket）、/api/health、/api/sessions（辅助验收）。
3. 把 frontend/ 目录以静态文件挂载到根路径，实现「一个进程同时提供前后端」。

启动命令（项目根目录）：
    python -m uvicorn backend.main:app --host 127.0.0.1 --port 8000
或：python run.py
"""
from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager
from pathlib import Path

from dotenv import load_dotenv
from fastapi import FastAPI, WebSocket
from fastapi.staticfiles import StaticFiles

from .ai_service import AIService
from .database import Database
from .websocket_handler import ConnectionManager

ROOT = Path(__file__).resolve().parent.parent
FRONTEND_DIR = ROOT / "frontend"
load_dotenv(ROOT / ".env")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger("alchemyst")


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


# 单例：整个进程共享一份数据库连接、AI 服务与任务注册表
# 自动化测试可用 ALCHEMYST_DB_PATH 指向独立数据库，避免污染演示数据
db = Database(Path(os.getenv("ALCHEMYST_DB_PATH", str(ROOT / "data" / "chat.db"))))
ai = AIService()
manager = ConnectionManager(
    db=db,
    ai=ai,
    idle_timeout=_env_float("IDLE_TIMEOUT_SECONDS", 30.0),
    max_message_length=_env_int("MAX_MESSAGE_LENGTH", 2000),
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await db.connect()
    await manager.start()
    log.info(
        "Alchemyst AI 已就绪 | 模式=%s | 服务商=%s | 模型=%s | 空闲阈值=%ss | DB=%s",
        ai.mode,
        ai.provider,
        ai.model,
        manager.idle_timeout,
        db.path,
    )
    yield
    await manager.stop()
    await db.close()
    log.info("服务已关闭")


app = FastAPI(
    title="Alchemyst AI 实时流式聊天系统",
    description="WebSocket + asyncio 任务取消 + SQLite 持久化的实时 AI 对话演示",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/api/health")
async def health() -> dict:
    """健康检查：可用 curl 验证运行模式与数据库状态，不泄露密钥。"""
    return {
        "status": "ok",
        "mode": ai.mode,
        "provider": ai.provider,
        "provider_label": ai.provider_label,
        "model": ai.describe()["model"],
        "configured_model": ai.model,
        "api_base": "" if ai.mock else ai.api_base,
        "mock_reason": ai.mock_reason,
        "idle_timeout": manager.idle_timeout,
        "session_count": len(await db.list_sessions()),
    }


@app.get("/api/models")
async def models() -> dict:
    """模型可用性自检：由后端用 SDK 查询上游 /models，密钥不下发、不打印。

    用于回答「配置的模型当前是否真的可调用」；MOCK 模式下
    明确返回 checked=false，绝不伪造模型列表。
    """
    return await ai.list_models()


@app.get("/api/sessions")
async def sessions() -> dict:
    """辅助接口：直接查看持久化结果（主流程仍走 WebSocket）。"""
    return {"sessions": await db.list_sessions()}


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket) -> None:
    await manager.handle(ws)


# 静态资源必须最后挂载，否则 "/" 会遮蔽 /ws 与 /api/*
app.mount("/", StaticFiles(directory=str(FRONTEND_DIR), html=True), name="frontend")
