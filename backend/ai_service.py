"""ai_service.py — 大模型流式服务与上下文构造

两条可互换的生成路径（对外暴露同一个 async generator 接口）：

* API 模式：调用 OpenAI 兼容的 /chat/completions，stream=True，
  逐行解析 SSE 响应，每拿到一个 delta.content 立刻 yield。
* MOCK 模式：没有密钥时的**本地模拟流式**。按词组切块 + await asyncio.sleep
  逐块 yield，复现真实链路的时序与取消点。它会在 hello 帧与界面上明确标注，
  绝不冒充真实大模型调用。

对外关键点：
* build_messages()：把「历史 + 被打断位置 + 用户新输入 + 触发原因」拼成 LLM 上下文。
* stream_reply()：异步生成器，调用方 `async for` 消费；每个 yield 之间的 await
  就是插话取消时的 CancelledError 注入点。
"""
from __future__ import annotations

import asyncio
import json
import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, AsyncGenerator

import httpx
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")  # 显式指定项目根，避免依赖启动时的 cwd

SYSTEM_PROMPT = (
    "你是 Alchemyst AI，正在进行一场类似「文字电话」的实时对话："
    "你的回复是边生成边发送的，用户可能随时插话打断你。"
    "请保持口语化、简洁（一般不超过 120 字），不要使用 Markdown 标题，"
    "不要重复已经说过的内容。"
)


class AIServiceError(Exception):
    """上游 API 不可用。调用方必须把错误显式告知前端，不得静默伪造成功。"""


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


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


@dataclass
class ReplyContext:
    """一次生成所需的全部上下文。"""

    history: list[dict[str, Any]] = field(default_factory=list)
    trigger: str = "user"  # user | greeting | idle
    user_text: str = ""
    interrupted_content: str = ""  # 刚刚被取消的那条回复已生成的部分


class AIService:
    def __init__(self) -> None:
        self.api_key: str = os.getenv("ALCHEMYST_API_KEY", "").strip()
        self.api_base: str = os.getenv(
            "ALCHEMYST_API_BASE", "https://api.openai.com/v1"
        ).strip().rstrip("/")
        self.model: str = os.getenv("ALCHEMYST_MODEL", "gpt-4o-mini").strip()
        self.mock: bool = (not self.api_key) or _env_bool("ALCHEMYST_MOCK")
        self.mock_delay: float = _env_float("MOCK_CHUNK_DELAY", 0.06)
        self.context_limit: int = _env_int("CONTEXT_MESSAGE_LIMIT", 20)

    @property
    def mode(self) -> str:
        return "mock" if self.mock else "api"

    def describe(self) -> dict[str, Any]:
        """下发给前端的运行模式信息。**绝不包含 api_key**。"""
        return {
            "mode": self.mode,
            "model": self.model if not self.mock else "local-mock-stream",
            "api_base": self.api_base if not self.mock else "",
            "context_limit": self.context_limit,
            "mock_chunk_delay": self.mock_delay,
            "note": (
                "本地模拟流式模式：未调用任何大模型 API，用于离线验证交互链路"
                if self.mock
                else "真实流式 API 模式"
            ),
        }

    # ---------------- 上下文构造 ----------------

    @staticmethod
    def _short(text: str, limit: int = 24) -> str:
        cleaned = re.sub(r"\s+", " ", (text or "").strip())
        return cleaned[:limit] + ("…" if len(cleaned) > limit else "")

    def build_messages(self, ctx: ReplyContext) -> list[dict[str, str]]:
        """把数据库历史翻译成 OpenAI 兼容的 messages 数组。

        被打断的 AI 回复会带着「[回复在此处被用户打断]」标记进入上下文，
        系统提示里再显式给出打断位置片段与用户最新输入，让模型能自然续答。
        """
        instructions = [SYSTEM_PROMPT]

        if ctx.interrupted_content:
            anchor = ctx.interrupted_content[-18:].replace("\n", " ")
            instructions.append(
                f"你上一条回复在「{anchor}」处被用户打断，只说到了这里。"
                f"用户随后说：「{self._short(ctx.user_text, 40)}」。"
                "请从打断处自然接续或直接回应用户的新问题，"
                "不要重复已经输出过的内容，也不要为被打断而道歉式地重讲一遍。"
            )
        if ctx.trigger == "greeting":
            instructions.append(
                "会话刚刚建立，还没有任何用户消息。请由你主动发起对话："
                "简短问候，说明这是一场可以随时插话的实时对话，并抛出一个开放话题。"
            )
        elif ctx.trigger == "idle":
            instructions.append(
                "用户已经沉默较长时间，也没有正在进行的回复。请主动、简短地询问一句，"
                "例如关心对方是否还在、是否需要换个讲法，不要长篇大论。"
            )

        messages: list[dict[str, str]] = [
            {"role": "system", "content": "\n".join(instructions)}
        ]

        for item in ctx.history:
            role = item.get("role")
            content = (item.get("content") or "").strip()
            if not content:
                continue  # 跳过尚未输出任何文本的 streaming 占位行
            if role == "user":
                messages.append({"role": "user", "content": content})
            elif role == "system":
                messages.append({"role": "system", "content": content})
            elif role == "ai":
                text = content
                if item.get("status") == "interrupted":
                    text += " [回复在此处被用户打断，未完成]"
                messages.append({"role": "assistant", "content": text})
        return messages

    # ---------------- 流式生成 ----------------

    async def stream_reply(self, ctx: ReplyContext) -> AsyncGenerator[str, None]:
        """统一入口：无论真实 API 还是 MOCK，调用方都用 `async for` 逐块消费。"""
        if self.mock:
            async for delta in self._mock_stream(ctx):
                yield delta
        else:
            async for delta in self._api_stream(ctx):
                yield delta

    async def _api_stream(self, ctx: ReplyContext) -> AsyncGenerator[str, None]:
        """真实流式：SSE 逐行解析。

        SSE 形如：
            data: {"choices":[{"delta":{"content":"你"}}]}
            data: [DONE]
        每个 content 片段立刻 yield，不等整段生成完成。
        """
        payload = {
            "model": self.model,
            "messages": self.build_messages(ctx),
            "stream": True,
            "temperature": 0.7,
        }
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
        }
        url = f"{self.api_base}/chat/completions"
        try:
            timeout = httpx.Timeout(60.0, connect=10.0)
            async with httpx.AsyncClient(timeout=timeout) as client:
                async with client.stream("POST", url, json=payload, headers=headers) as resp:
                    if resp.status_code != 200:
                        body = (await resp.aread()).decode("utf-8", "replace")[:300]
                        raise AIServiceError(f"上游返回 HTTP {resp.status_code}: {body}")
                    async for line in resp.aiter_lines():
                        if not line or not line.startswith("data:"):
                            continue
                        data = line[len("data:") :].strip()
                        if data == "[DONE]":
                            break
                        try:
                            obj = json.loads(data)
                        except json.JSONDecodeError:
                            continue
                        choices = obj.get("choices") or []
                        if not choices:
                            continue
                        delta = (choices[0].get("delta") or {}).get("content")
                        if delta:
                            yield delta
        except httpx.HTTPError as exc:
            raise AIServiceError(f"请求大模型 API 失败：{exc}") from exc

    def _mock_reply(self, ctx: ReplyContext) -> str:
        """规则模板回复：显式引用被打断片段与用户新输入，便于验证续答逻辑。

        注意：这是**本地模拟**，不具备语义理解，仅用于验证流式 / 中断链路。
        """
        topic = self._short(ctx.user_text, 20) or "刚才的话题"

        if ctx.trigger == "greeting":
            return (
                "你好，我是 Alchemyst AI。这是一场文字电话式的实时对话："
                "我会一边想一边把话说出来，你可以随时插话打断我，不必等我讲完。"
                "被打断的部分会保留在聊天记录里，我会接上你新的问题继续说。"
                "我们先从哪儿聊起？可以说说你最近在做的事，或者随便抛一个好奇的问题给我。"
            )
        if ctx.trigger == "idle":
            return (
                "发现你有一会儿没说话了，还在吗？可能是我刚才讲得太长，"
                "也可能你正在想事情。要不要我换个更简短的说法，"
                "或者我们直接聊你最关心的那一点？你随时开口就行，我这边可以马上接上。"
            )
        if ctx.interrupted_content:
            anchor = ctx.interrupted_content[-16:].replace("\n", " ")
            return (
                f"收到，我马上切到你新说的内容。刚才我讲到「{anchor}」这里就被打断了，"
                "那部分已经留在记录里，我们不再重复。"
                f"关于你刚提到的「{topic}」，我的理解可以这样拆："
                "先确认你更关心结论还是过程；如果只要结论，我就给出三条要点；"
                "如果希望展开，我再按步骤补上细节和例子。你想从哪一条开始？"
            )
        return (
            f"关于「{topic}」，我先给一个直观的判断：这类问题可以拆成目标、现状和约束三块。"
            "目标决定值不值得做，现状决定从哪里切入，约束决定哪些方案要先排除。"
            "按这个顺序走，往往比一上来就找答案更稳。"
            "另外我可以随时被打断，你可以直接让我跳到最想听的那部分，"
            "我会从当前这句话停下的地方接上新话题。"
        )

    async def _mock_stream(self, ctx: ReplyContext) -> AsyncGenerator[str, None]:
        """按 3 字符切块输出；每次 await asyncio.sleep 都是一个取消点。"""
        text = self._mock_reply(ctx)
        for i in range(0, len(text), 3):
            await asyncio.sleep(self.mock_delay)
            yield text[i : i + 3]
