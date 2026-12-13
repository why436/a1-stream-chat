"""database.py — SQLite 持久化层（aiosqlite 异步驱动）

职责边界：只负责「会话 / 消息」的 CRUD 与表结构，不含任何 WebSocket 或 AI 逻辑。

设计要点（答辩可讲）：
1. WAL 日志模式：流式回复时高频 UPDATE，WAL 让读写不互相阻塞。
2. messages.id 自增主键：是消息顺序的唯一依据（时间戳可能相同）。
3. 每条 AI 消息先插入 status='streaming' 的空占位，每个 chunk 追加写库，
   因此即使被打断 / 进程崩溃，已生成文本也不会丢。
4. status='interrupted' 是业务状态而非删除，用于下一轮上下文重建。
5. 全部 SQL 使用 ? 参数绑定，杜绝 SQL 注入。
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import aiosqlite

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DB_PATH = ROOT / "data" / "chat.db"

SCHEMA = """
CREATE TABLE IF NOT EXISTS sessions (
    id          TEXT PRIMARY KEY,
    title       TEXT NOT NULL,
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS messages (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id  TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    role        TEXT NOT NULL CHECK (role IN ('user', 'ai', 'system')),
    content     TEXT NOT NULL DEFAULT '',
    status      TEXT NOT NULL DEFAULT 'complete',
    created_at  TEXT NOT NULL,
    meta        TEXT NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_messages_session_id ON messages(session_id, id);
"""


def now_iso() -> str:
    """UTC ISO8601 时间戳，服务端统一生成，前端只做本地化显示。"""
    return datetime.now(timezone.utc).isoformat()


def _row(row: aiosqlite.Row) -> dict[str, Any]:
    data = {key: row[key] for key in row.keys()}
    if isinstance(data.get("preview"), str):
        data["preview"] = " ".join(data["preview"].split())  # 压平换行，列表预览更干净
    if "meta" in data:
        try:
            data["meta"] = json.loads(data["meta"] or "{}")
        except (json.JSONDecodeError, TypeError):
            data["meta"] = {}
        if not isinstance(data["meta"], dict):
            data["meta"] = {}
    return data


class Database:
    """对 aiosqlite 连接的薄封装。所有方法都是 async，供 FastAPI 事件循环直接调用。"""

    def __init__(self, path: Path | str = DEFAULT_DB_PATH) -> None:
        self.path = Path(path)
        self._conn: aiosqlite.Connection | None = None

    @property
    def conn(self) -> aiosqlite.Connection:
        if self._conn is None:
            raise RuntimeError("Database 尚未 connect()，请检查 lifespan 是否执行")
        return self._conn

    async def connect(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = await aiosqlite.connect(str(self.path))
        self._conn.row_factory = aiosqlite.Row
        await self._conn.execute("PRAGMA foreign_keys = ON")
        await self._conn.execute("PRAGMA journal_mode = WAL")
        await self._conn.execute("PRAGMA busy_timeout = 5000")
        await self._conn.executescript(SCHEMA)
        await self._conn.commit()
        await self.repair_streaming_messages()

    async def repair_streaming_messages(self) -> int:
        """启动自检：修复上次进程被强杀时残留的 streaming 行。

        有内容 → 定稿为 interrupted（保留已生成文本，不丢历史）；
        无内容 → 删除空占位行。保证数据库里不存在永久的「生成中」僵尸状态。
        """
        cursor = await self.conn.execute(
            "DELETE FROM messages WHERE status = 'streaming' AND content = ''"
        )
        removed = cursor.rowcount
        await cursor.close()
        cursor = await self.conn.execute(
            "UPDATE messages SET status = 'interrupted' WHERE status = 'streaming'"
        )
        recovered = cursor.rowcount
        await cursor.close()
        await self.conn.commit()
        return int((removed or 0) + (recovered or 0))

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    # ---------------- sessions ----------------

    async def create_session(self, title: str) -> dict[str, Any]:
        import uuid

        session_id = uuid.uuid4().hex
        ts = now_iso()
        await self.conn.execute(
            "INSERT INTO sessions (id, title, created_at, updated_at) VALUES (?, ?, ?, ?)",
            (session_id, title, ts, ts),
        )
        await self.conn.commit()
        return await self.get_session(session_id)  # type: ignore[return-value]

    async def get_session(self, session_id: str) -> dict[str, Any] | None:
        cursor = await self.conn.execute("SELECT * FROM sessions WHERE id = ?", (session_id,))
        row = await cursor.fetchone()
        await cursor.close()
        return _row(row) if row else None

    async def list_sessions(self) -> list[dict[str, Any]]:
        sql = """
            SELECT s.*,
                   (SELECT COUNT(*) FROM messages m WHERE m.session_id = s.id) AS message_count,
                   (SELECT substr(m.content, 1, 60) FROM messages m
                     WHERE m.session_id = s.id ORDER BY m.id DESC LIMIT 1) AS preview
            FROM sessions s
            ORDER BY s.updated_at DESC, s.created_at DESC
        """
        cursor = await self.conn.execute(sql)
        rows = await cursor.fetchall()
        await cursor.close()
        return [_row(r) for r in rows]

    async def touch_session(self, session_id: str) -> None:
        await self.conn.execute(
            "UPDATE sessions SET updated_at = ? WHERE id = ?", (now_iso(), session_id)
        )
        await self.conn.commit()

    async def rename_session(self, session_id: str, title: str) -> None:
        await self.conn.execute(
            "UPDATE sessions SET title = ?, updated_at = ? WHERE id = ?",
            (title, now_iso(), session_id),
        )
        await self.conn.commit()

    async def delete_session(self, session_id: str) -> bool:
        cursor = await self.conn.execute("DELETE FROM sessions WHERE id = ?", (session_id,))
        await self.conn.commit()
        deleted = cursor.rowcount > 0
        await cursor.close()
        return deleted

    # ---------------- messages ----------------

    async def add_message(
        self,
        session_id: str,
        role: str,
        content: str = "",
        status: str = "complete",
        meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """插入一条消息并返回完整行。

        流式回复时先插入 (content='', status='streaming') 的占位行，
        后续用 append_message_content 逐块追加。
        """
        payload = json.dumps(meta or {}, ensure_ascii=False)
        cursor = await self.conn.execute(
            "INSERT INTO messages (session_id, role, content, status, created_at, meta) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (session_id, role, content, status, now_iso(), payload),
        )
        message_id = cursor.lastrowid
        await cursor.close()
        await self.conn.commit()
        await self.touch_session(session_id)
        return await self.get_message(message_id)  # type: ignore[return-value]

    async def get_message(self, message_id: int) -> dict[str, Any] | None:
        cursor = await self.conn.execute("SELECT * FROM messages WHERE id = ?", (message_id,))
        row = await cursor.fetchone()
        await cursor.close()
        return _row(row) if row else None

    async def append_message_content(self, message_id: int, delta: str) -> None:
        """SQL 层原子追加：content = content || ?，避免「读-改-写」竞态。"""
        await self.conn.execute(
            "UPDATE messages SET content = content || ? WHERE id = ?", (delta, message_id)
        )
        await self.conn.commit()

    async def finalize_message(
        self, message_id: int, status: str, meta: dict[str, Any] | None = None
    ) -> None:
        """把 streaming 占位行定稿为 complete / interrupted。"""
        if meta is None:
            await self.conn.execute(
                "UPDATE messages SET status = ? WHERE id = ?", (status, message_id)
            )
        else:
            await self.conn.execute(
                "UPDATE messages SET status = ?, meta = ? WHERE id = ?",
                (status, json.dumps(meta, ensure_ascii=False), message_id),
            )
        await self.conn.commit()

    async def get_messages(self, session_id: str) -> list[dict[str, Any]]:
        """全量历史，按自增 id 升序（前端渲染 / 重连恢复用）。"""
        cursor = await self.conn.execute(
            "SELECT * FROM messages WHERE session_id = ? ORDER BY id ASC", (session_id,)
        )
        rows = await cursor.fetchall()
        await cursor.close()
        return [_row(r) for r in rows]

    async def get_recent_messages(self, session_id: str, limit: int) -> list[dict[str, Any]]:
        """最近 limit 条，仍按时间正序返回（构造 LLM 上下文用）。"""
        cursor = await self.conn.execute(
            "SELECT * FROM messages WHERE session_id = ? ORDER BY id DESC LIMIT ?",
            (session_id, max(1, limit)),
        )
        rows = await cursor.fetchall()
        await cursor.close()
        return [_row(r) for r in reversed(rows)]

    async def count_messages(self, session_id: str) -> int:
        cursor = await self.conn.execute(
            "SELECT COUNT(*) AS n FROM messages WHERE session_id = ?", (session_id,)
        )
        row = await cursor.fetchone()
        await cursor.close()
        return int(row["n"]) if row else 0
