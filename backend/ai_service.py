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


def _first_env(*names: str, default: str = "") -> str:
    """按优先级读取第一个非空环境变量。

    兼容项目原生命名 ALCHEMYST_* 与通用命名 AI_*，
    便于按不同考核 / 部署要求填写 AI_API_KEY / AI_BASE_URL / AI_MODEL。
    仅返回已设置值，不写入文件、不打印密钥。
    """
    for name in names:
        value = os.getenv(name, "").strip()
        if value:
            return value
    return default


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
        # 两套命名都支持；密钥只存在于后端进程内存，不进入任何下发帧或日志。
        self.api_key: str = _first_env("ALCHEMYST_API_KEY", "AI_API_KEY")
        self.api_base: str = _first_env(
            "ALCHEMYST_API_BASE", "AI_BASE_URL", default="https://api.openai.com/v1"
        ).rstrip("/")
        self.model: str = _first_env("ALCHEMYST_MODEL", "AI_MODEL", default="gpt-4o-mini")
        self.mock: bool = (
            (not self.api_key)
            or _env_bool("ALCHEMYST_MOCK")
            or _env_bool("AI_MOCK")
        )
        self.mock_delay: float = _env_float("MOCK_CHUNK_DELAY", 0.06)
        self.context_limit: int = _env_int("CONTEXT_MESSAGE_LIMIT", 20)

    @property
    def mode(self) -> str:
        return "mock" if self.mock else "api"

    @property
    def mock_reason(self) -> str:
        """把「为什么没走真实 API」变成可查询、可讲解的显式状态。"""
        if not self.mock:
            return ""
        if not self.api_key:
            return "未配置 API Key"
        return "ALCHEMYST_MOCK / AI_MOCK 被显式设为 true"

    def describe(self) -> dict[str, Any]:
        """下发给前端的运行模式信息。**绝不包含 api_key**。"""
        return {
            "mode": self.mode,
            "model": self.model if not self.mock else "local-mock-stream",
            "api_base": self.api_base if not self.mock else "",
            "context_limit": self.context_limit,
            "mock_chunk_delay": self.mock_delay,
            "mock_reason": self.mock_reason,
            "note": (
                f"本地模拟流式模式：未调用任何大模型 API（原因：{self.mock_reason}）"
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

    # 本地模拟只做字面关键词匹配，命中顺序即优先级；**不具备语义理解**
    _TOPIC_KEYWORDS: dict[str, tuple[str, ...]] = {
        "身份": ("你是谁", "你能做", "叫什么", "真 ai", "真模型", "死数据", "模拟", "密钥", "大模型", "谁开发"),
        "技术": ("websocket", "sqlite", "asyncio", "fastapi", "python", "数据库", "事务", "流式", "取消", "架构", "api", "wal", "sse", "异步", "索引", "缓存", "协议", "握手", "并发", "线程"),
        "生活": ("天气", "吃", "玩", "周末", "电影", "音乐", "心情", "累", "睡", "旅行", "游戏", "今天", "几点"),
    }

    @classmethod
    def _topic_of(cls, text: str) -> str:
        low = text.lower()
        for name, words in cls._TOPIC_KEYWORDS.items():
            if any(w in low for w in words):
                return name
        return "通用"

    @staticmethod
    def _context_hint(ctx: ReplyContext, current: str) -> tuple[int, str]:
        """从历史取「第几轮 / 上一个话题」，让连续对话的回复也随之变化。"""
        turns = sum(1 for h in ctx.history if h.get("role") == "user")
        prev = ""
        for h in reversed(ctx.history):
            if h.get("role") != "user":
                continue
            c = (h.get("content") or "").strip()
            if c and c != current:
                prev = AIService._short(c, 12)
                break
        return turns, prev

    def _mock_answer(self, ctx: ReplyContext) -> str:
        """按「主题词 + 句式 + 上下文轮次」组合出不同的本地模拟回复。

        全部是确定性规则（同一输入必得同一输出），便于讲解与回归测试；
        hello 帧与界面徽章已明确标注模拟模式，绝不冒充真实大模型。
        """
        text = (ctx.user_text or "").strip()
        topic = self._short(text, 18) or "刚才的话题"
        kind = self._topic_of(text)
        variant = sum(ord(ch) for ch in text) % 3
        turns, prev = self._context_hint(ctx, text)

        cores = {
            "技术": (
                f"「{topic}」在工程上可以拆成三层：连接层管时序，状态层管谁在说话，恢复层管断线后从哪儿接上。",
                f"聊「{topic}」我会先盯住两件事：谁负责创建与清理，以及中途取消时已经产生的数据留在哪。",
                f"关于「{topic}」，容易踩的坑是把「能跑通」当成「能打断」；分界在于每个等待点是否可取消。",
            ),
            "生活": (
                f"「{topic}」这个我得先说实话：当前是本地模拟模式，没有联网数据，给不了实时天气或外部信息。",
                f"你说「{topic}」——我只在本地跑规则模拟，查不到外部信息，不过可以陪你把话题拆开聊聊。",
                f"听到「{topic}」了。先说清边界：我没有联网能力，只能按你输入的词句现组织一段回应。",
            ),
            "身份": (
                f"直接回答「{topic}」：我是本地规则模拟，不是大模型；回复按关键词、句式和历史轮次即时生成。",
                f"关于「{topic}」，坦白讲：这里没有调用任何大模型 API，流式与插话链路是真的，语义理解是模拟的。",
                f"你问「{topic}」，我照实说：无密钥时跑本地模拟，用来验证逐块输出、取消和持久化。",
            ),
            "通用": (
                f"「{topic}」我可以先给一个框架：把目标、现状、约束分开看，再决定哪一步值得先做。",
                f"围绕「{topic}」，比起直接下结论，我更想先确认你关心的是结论还是推演过程。",
                f"「{topic}」这个角度挺有意思，我会先给一个可验证的判断，再留出被你随时改写的余地。",
            ),
        }
        core = cores[kind][variant]

        brief = any(k in text for k in ("一句话", "简短", "简单说", "说重点", "只说结论"))
        detail = any(k in text for k in ("详细", "展开", "具体", "举例", "深入"))
        howto = any(k in text for k in ("怎么做", "如何实现", "如何做", "步骤", "怎么实现", "实现"))
        why = any(k in text for k in ("为什么", "原因", "为何"))

        if brief:
            body = f"一句话回答：{core.split('。')[0]}。别的先不展开。"
        elif detail:
            body = f"{core} 展开说：先圈定范围，再拆出能单独验证的最小环节，最后检查异常与断线路径。"
        elif howto:
            body = f"{core} 落地顺序：① 定清边界与状态；② 让每个等待点可取消；③ 断线后能重放未丢的内容。"
        elif why:
            body = f"{core} 之所以这样设计，是为了让「随时插话」和「不丢已说出的内容」同时成立。"
        else:
            body = f"{core} 我先给这个判断，你可以让我直接跳到更想听的那一层。"

        turn_line = f"这是本会话第 {turns + 1} 轮。" if turns else "这是我们在这段会话里的第一轮。"
        prev_line = f"你上一轮提到「{prev}」，我一并算进上下文了。" if prev else ""
        closings = (
            "随时插话，我会立刻停下并保留已说出的部分。",
            "说到一半直接打断就行，记录不会丢。",
            "你要换话题，我马上从当前这句停下的地方接上。",
        )
        return f"{turn_line}{prev_line}{body}{closings[variant]}"

    def _mock_reply(self, ctx: ReplyContext) -> str:
        """本地模拟回复：固定开场白 + 按输入与上下文差异化的正文。

        注意：这是规则模拟，不具备语义理解；界面与 hello 帧已明确标注，
        仅用于验证流式输出 / 插话取消 / 持久化链路。
        """
        if ctx.trigger == "greeting":
            return (
                "你好，我是 Alchemyst AI。这是一场文字电话式的实时对话："
                "我会一边想一边把话说出来，你可以随时插话打断我，不必等我讲完。"
                "被打断的部分会保留在聊天记录里，我会接上你新的问题继续说。"
                "我们先从哪儿聊起？可以说说你最近在做的事，或者随便抛一个好奇的问题给我。"
            )
        if ctx.trigger == "idle":
            n = sum(1 for h in ctx.history if h.get("role") == "ai")
            return [
                "发现你有一会儿没说话了，还在吗？可能是我刚才讲得太长，"
                "也可能你正在想事情。要不要我换个更简短的说法，或者我们直接聊你最关心的那一点？",
                "我这边先停一下——你是不是正在想事情？需要我把刚才那段压成三句话，"
                "还是干脆换个话题？你随时开口，我马上接上。",
                "好久没等到你的消息。要不要我直接从你最关心的那一点继续，"
                "或者先由我抛个新问题？不用等我讲完，直接插话就行。",
            ][n % 3]
        if ctx.interrupted_content:
            anchor = ctx.interrupted_content[-16:].replace("\n", " ")
            return (
                f"收到，我停在「{anchor}」这里，刚才被打断的部分已经保留在记录里，不再重复。"
                + self._mock_answer(ctx)
            )
        return self._mock_answer(ctx)

    async def _mock_stream(self, ctx: ReplyContext) -> AsyncGenerator[str, None]:
        """按 3 字符切块输出；每次 await asyncio.sleep 都是一个取消点。"""
        text = self._mock_reply(ctx)
        for i in range(0, len(text), 3):
            await asyncio.sleep(self.mock_delay)
            yield text[i : i + 3]
