"""ai_service.py — OpenAI 兼容流式模型服务与上下文构造

两条可互换的生成路径（对外暴露同一个 async generator 接口）：

* API 模式（配置任一服务商的 API Key 后，**默认主路径**）：
  使用 ``openai.AsyncOpenAI`` 调用 OpenAI 兼容 ``/chat/completions``，
  ``stream=True``，逐块消费 SSE 的 ``choices[0].delta.content`` 并立刻 yield。
  支持的服务商由 PROVIDER_PRESETS 描述（DeepSeek / 智谱 BigModel），
  「填了哪个 KEY 就自动选哪套 base_url / model」，真实模型生成，
  **没有任何规则模板 / 固定回复参与**。
* MOCK 模式（无密钥或显式强制）：
  明确标注「本地模拟 · 未调用真实模型」的降级占位流。它只回显输入、
  轮次与打断位置，不生成看似智能的答案，**绝不伪装真实 AI**。
  用途仅为离线验证 WebSocket 逐块推送、插话取消与 SQLite 持久化
  （对应 A1 考核题目「无密钥时提供明确的模拟流式回复模式」）。

安全约定：
    API Key 只在**后端进程内**由 SDK 读取；不进入任何下发帧、日志、
    异常文本或数据库。所有上游异常经 safe_text() 脱敏后才对外。
"""
from __future__ import annotations

import asyncio
import logging
import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, AsyncGenerator

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")  # 显式指定项目根，避免依赖启动时的 cwd
log = logging.getLogger("alchemyst.ai")

SYSTEM_PROMPT = (
    "你是 Alchemyst AI，正在进行一场类似「文字电话」的实时对话："
    "你的回复是边生成边发送的，用户可能随时插话打断你。"
    "请保持口语化、简洁（一般不超过 120 字），不要使用 Markdown 标题，"
    "不要重复已经说过的内容。"
)

# 服务商预设：OpenAI Chat Completion 协议 + Bearer API Key + SSE 流式。
# 只描述「公开端点 / 模型名 / 环境变量名」，**不含任何密钥**。
PROVIDER_PRESETS: dict[str, dict[str, Any]] = {
    "deepseek": {
        "label": "DeepSeek",
        "key_envs": ("DEEPSEEK_API_KEY",),
        "key_env_name": "DEEPSEEK_API_KEY",
        "base": "https://api.deepseek.com",
        "base_envs": ("DEEPSEEK_API_BASE",),
        "model": "deepseek-chat",
        "model_envs": ("DEEPSEEK_MODEL",),
        "model_env_name": "DEEPSEEK_MODEL",
        "model_hint": "deepseek-flash / deepseek-v4-pro",
    },
    "zhipu": {
        "label": "智谱 BigModel",
        "key_envs": ("ZHIPUAI_API_KEY", "ZHIPU_API_KEY", "GLM_API_KEY", "BIGMODEL_API_KEY"),
        "key_env_name": "ZHIPUAI_API_KEY",
        "base": "https://open.bigmodel.cn/api/paas/v4",
        "base_envs": ("ZHIPU_API_BASE", "ZHIPUAI_BASE_URL"),
        "model": "glm-4.7",
        "model_envs": ("ZHIPU_MODEL", "GLM_MODEL"),
        "model_env_name": "ZHIPU_MODEL",
        "model_hint": "glm-4.7 / glm-4.7-flashx",
    },
}
PROVIDER_ORDER = ("deepseek", "zhipu")
# 通用别名：没有服务商专属 Key 时生效，可接任意 OpenAI 兼容端点
GENERIC_KEY_ENVS = ("AI_API_KEY", "ALCHEMYST_API_KEY")
GENERIC_BASE_ENVS = ("AI_BASE_URL", "ALCHEMYST_API_BASE")
GENERIC_MODEL_ENVS = ("AI_MODEL", "ALCHEMYST_MODEL")


class AIServiceError(Exception):
    """上游 API 不可用。携带结构化错误码与用户可执行的修复建议。

    调用方必须把它显式告知前端，不得静默伪造成功、不得回退到假回复。
    """

    def __init__(self, message: str, code: str = "AI_UPSTREAM_ERROR", hint: str = "") -> None:
        super().__init__(message)
        self.code = code
        self.hint = hint or "请检查服务端日志、网络/代理与账户状态后重试。"


def safe_text(text: Any, limit: int = 300) -> str:
    """脱敏 + 截断：确保上游异常文本里不会夹带 API Key。

    任何形如 sk-xxxxxx / Bearer xxxxxx / api_key=xxxxxx 的串都会被替换；
    该函数用于所有对外消息与日志，是「不记录密钥」的硬保证。
    """
    s = str(text)
    s = re.sub(r"sk-[A-Za-z0-9_\-]{8,}", "sk-***", s, flags=re.I)
    s = re.sub(r"(Bearer\s+)[A-Za-z0-9_\-\.]{8,}", r"\1***", s, flags=re.I)
    s = re.sub(
        r"(api[_-]?key[\"'\s:=]+)[A-Za-z0-9_\-\.]{8,}", r"\1***", s, flags=re.I
    )
    return s[:limit]


def _first_env(*names: str, default: str = "") -> str:
    """按优先级读取第一个非空环境变量；不写入文件、不打印密钥。"""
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
        # 服务商自动探测：AI_PROVIDER 可显式指定（deepseek / zhipu / auto）。
        # 按「填了哪个专属 Key」选择预设，选中后独占该服务商的 base/model，
        # 避免遗留的通用别名把请求打到错误端点。
        explicit = os.getenv("AI_PROVIDER", "auto").strip().lower()
        order = [explicit] if explicit in PROVIDER_PRESETS else list(PROVIDER_ORDER)
        chosen: tuple[str, dict[str, Any], str] | None = None
        for name in order:
            preset = PROVIDER_PRESETS[name]
            key = _first_env(*preset["key_envs"])
            if key:
                chosen = (name, preset, key)
                break

        if chosen is None and explicit in PROVIDER_PRESETS:
            # 显式指定却没填 Key：不回退到别家，明确报告缺哪个变量
            preset = PROVIDER_PRESETS[explicit]
            self.provider, self.provider_label, self.api_key = explicit, preset["label"], ""
            self.api_base = _first_env(*preset["base_envs"], default=preset["base"]).rstrip("/")
            self.model = _first_env(*preset["model_envs"], default=preset["model"])
        elif chosen is not None:
            name, preset, self.api_key = chosen
            self.provider, self.provider_label = name, preset["label"]
            self.api_base = _first_env(*preset["base_envs"], default=preset["base"]).rstrip("/")
            self.model = _first_env(*preset["model_envs"], default=preset["model"])
        else:
            generic_key = _first_env(*GENERIC_KEY_ENVS)
            if generic_key:
                # 任意 OpenAI 兼容端点（通用别名）
                self.provider, self.provider_label = "openai-compatible", "OpenAI 兼容端点"
                self.api_key = generic_key
                self.api_base = _first_env(
                    *GENERIC_BASE_ENVS, default=PROVIDER_PRESETS["deepseek"]["base"]
                ).rstrip("/")
                self.model = _first_env(*GENERIC_MODEL_ENVS, default="gpt-4o-mini")
            else:
                # 完全无密钥：用中性预设填充描述，保证 provider/base/model 一致，
                # MOCK 模式下不会发起任何请求。
                fallback = PROVIDER_PRESETS["deepseek"]
                self.provider, self.provider_label = "deepseek", fallback["label"]
                self.api_key = ""
                self.api_base, self.model = fallback["base"], fallback["model"]

        preset = PROVIDER_PRESETS.get(self.provider, {})
        self.key_env_name: str = preset.get("key_env_name", GENERIC_KEY_ENVS[0])
        self.model_env_name: str = preset.get("model_env_name", GENERIC_MODEL_ENVS[0])
        self.model_hint: str = preset.get("model_hint", "请查阅服务商模型文档")

        force_mock = any(
            _env_bool(n)
            for n in ("DEEPSEEK_MOCK", "ZHIPU_MOCK", "ALCHEMYST_MOCK", "AI_MOCK")
        )
        # 无密钥 → 明确标注的降级模式；有密钥且未强制 → 真实 API
        self.mock: bool = (not self.api_key) or force_mock
        self.mock_delay: float = _env_float("MOCK_CHUNK_DELAY", 0.06)
        self.context_limit: int = _env_int("CONTEXT_MESSAGE_LIMIT", 20)
        self.request_timeout: float = _env_float("AI_REQUEST_TIMEOUT_SECONDS", 60.0)
        # 上游偶发 Connection error / 5xx / 限流时，在「尚未产出任何 delta」前重试，
        # 避免重复内容；一旦开始输出就绝不重试（否则会与已落库片段冲突）。
        self.stream_retries: int = _env_int("AI_STREAM_RETRIES", 3)
        # Windows 常设系统级 HTTPS_PROXY；实测「插话强关 SSE 后」经该代理的新请求
        # 会连续 Connection error。默认让上游客户端直连，需要代理时显式开启此开关。
        self.trust_env_proxy: bool = _env_bool("AI_TRUST_ENV_PROXY", False)

    @property
    def mode(self) -> str:
        return "mock" if self.mock else "api"

    @property
    def mock_reason(self) -> str:
        """把「为什么没走真实 API」变成可查询、可讲解的显式状态。"""
        if not self.mock:
            return ""
        if not self.api_key:
            return f"未配置 {self.key_env_name}（或 AI_API_KEY / ALCHEMYST_API_KEY）"
        return "DEEPSEEK_MOCK / ZHIPU_MOCK / ALCHEMYST_MOCK / AI_MOCK 被显式设为 true"

    def describe(self) -> dict[str, Any]:
        """下发给前端的运行模式信息。**绝不包含 api_key 字段或值**。"""
        mock = self.mock
        return {
            "mode": self.mode,
            "provider": self.provider,
            "provider_label": self.provider_label,
            "model": "local-mock-stream" if mock else self.model,
            "configured_model": self.model,
            "api_base": "" if mock else self.api_base,
            "context_limit": self.context_limit,
            "mock_chunk_delay": self.mock_delay,
            "mock_reason": self.mock_reason,
            "note": (
                f"本地模拟流式模式：未调用任何大模型 API（原因：{self.mock_reason}）；"
                "此模式下产生的文本均为占位说明，不是 AI 回答"
                if mock
                else f"真实流式 API 模式：由 {self.provider_label} / {self.model} 逐块生成"
            ),
        }

    # ---------------- 模型可用性自检（密钥仍只在后端） ----------------

    def _new_client(self):
        """统一的出站客户端工厂：流式生成与 /models 查询共用同一套代理 / 超时 / 重试策略。

        避免「一处直连、一处跟随系统代理」导致同一凭据下表现不一致；
        AI_TRUST_ENV_PROXY 是唯一的开关（见 .env.example）。
        """
        from openai import AsyncOpenAI
        import httpx

        http_client = httpx.AsyncClient(
            trust_env=self.trust_env_proxy, timeout=self.request_timeout
        )
        client = AsyncOpenAI(
            api_key=self.api_key,
            base_url=self.api_base,
            timeout=self.request_timeout,
            max_retries=2,  # SDK 层兜一次连接建立阶段的瞬时故障
            http_client=http_client,
        )
        return client, http_client

    async def list_models(self) -> dict[str, Any]:
        """调用上游 /models 列出真实可用模型，判断配置的模型是否可用。

        供 GET /api/models 与真实验收 A00 使用。返回内容不含密钥。
        MOCK 模式下明确返回 checked=false，绝不假装有模型列表。
        查询客户端与流式生成共用 _new_client()，并对瞬时连接故障做有界重试。
        """
        if self.mock:
            return {
                "checked": False,
                "reason": self.mock_reason,
                "models": [],
                "configured_model": self.model,
                "available": None,
            }
        retryable = {"AI_CONNECTION_FAILED", "AI_TIMEOUT", "AI_UPSTREAM_5XX", "AI_RATE_LIMIT"}
        err: AIServiceError | None = None
        for attempt in range(1, 3):
            client, http_client = self._new_client()
            try:
                page = await client.models.list()
                names = sorted(item.id for item in page.data)
                available = self.model in names
                return {
                    "checked": True,
                    "provider": self.provider,
                    "api_base": self.api_base,
                    "models": names,
                    "configured_model": self.model,
                    "available": available,
                    "hint": (
                        "" if available else
                        f"配置的模型 {self.model} 不在上游可用列表中；"
                        f"可尝试 {self.model_hint}，"
                        f"请修改 .env 的 {self.model_env_name} 后重启服务。"
                    ),
                }
            except Exception as exc:  # noqa: BLE001
                err = self._classify(exc)
                if err.code not in retryable or attempt >= 2:
                    break
                await asyncio.sleep(0.4 * attempt)
            finally:
                try:
                    await client.close()
                except BaseException:
                    pass
                try:
                    await http_client.aclose()
                except BaseException:
                    pass
        return {
            "checked": False,
            "provider": self.provider,
            "models": [],
            "configured_model": self.model,
            "available": None,
            "code": err.code if err else "AI_UPSTREAM_ERROR",
            "error": safe_text(str(err)) if err else "无法查询上游模型列表",
            "hint": err.hint if err else "请检查网络与服务商状态后重试。",
        }

    # ---------------- 上下文构造 ----------------

    @staticmethod
    def _short(text: str, limit: int = 24) -> str:
        cleaned = re.sub(r"\s+", " ", (text or "").strip())
        return cleaned[:limit] + ("…" if len(cleaned) > limit else "")

    def build_messages(self, ctx: ReplyContext) -> list[dict[str, str]]:
        """把「历史 + 被打断位置 + 用户新输入」翻译成 OpenAI 兼容 messages。

        被打断的 AI 回复带「[回复在此处被用户打断]」标记进入上下文；
        系统提示里再显式给出打断位置片段与用户最新输入，让模型自然续答。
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
                "例如关心对方是否还在、是否需要换个讲法，不要长篇大论；"
                "严禁重复、复述或续写你上一条回复的内容，也不要继续回答上一个问题。"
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

        # 智谱等 OpenAI 兼容端点要求 messages 至少含一条 user 消息。
        # 服务端主动触发（greeting / idle）**必须无条件在末尾追加**一条协议级
        # user 消息：历史里往往已有用户消息，但最后一条是 assistant 的完整回复，
        # 若不在末尾给出新的 user 请求，模型会续写/复述上一条回复，
        # 界面上就表现为「同一段话重复两遍」。该消息不写入数据库、不显示在界面，
        # 界面上仍表现为 AI 主动发起对话。
        if ctx.trigger == "greeting":
            messages.append(
                {"role": "user", "content":
                 "[会话刚建立，还没有用户发言。请你主动开口问候并提出一个开放话题]"}
            )
        elif ctx.trigger == "idle":
            messages.append(
                {"role": "user", "content":
                 "[用户此刻没有新发言，请你主动开口，用一句简短口语化的话关心对方或换个角度提问。"
                 "严禁重复、复述或续写你上一条回复的内容，不要回答上一个问题，也不要长篇大论]"}
            )
        elif not any(m["role"] == "user" for m in messages):
            # 用户触发但历史异常缺失 user 行时的兜底，正常路径不会走到。
            messages.append({"role": "user", "content": ctx.user_text.strip() or "请继续"})
        return messages

    # ---------------- 流式生成 ----------------

    async def stream_reply(self, ctx: ReplyContext) -> AsyncGenerator[str, None]:
        """统一入口：调用方 `async for` 逐块消费，yield 之间即取消点。"""
        if self.mock:
            async for delta in self._mock_stream(ctx):
                yield delta
        else:
            async for delta in self._api_stream(ctx):
                yield delta

    async def _api_stream(self, ctx: ReplyContext) -> AsyncGenerator[str, None]:
        """真实流式：OpenAI 兼容 SDK + stream=True。

        每个 SSE chunk 的 delta.content 立刻 yield；被 task.cancel() 时
        CancelledError 在 await 点抛出，finally 关闭底层 SSE 连接，
        保证旧任务不再从网络读到内容（避免插话后消息混乱）。
        """
        messages = self.build_messages(ctx)
        retryable = {"AI_CONNECTION_FAILED", "AI_TIMEOUT", "AI_UPSTREAM_5XX", "AI_RATE_LIMIT"}
        last_error: AIServiceError | None = None

        for attempt in range(1, max(1, self.stream_retries) + 1):
            client, http_client = self._new_client()
            stream = None
            produced = False
            try:
                stream = await client.chat.completions.create(
                    model=self.model,
                    messages=messages,
                    stream=True,
                )
                # 显式校验上游确实是 SSE：若 stream=true 未生效、上游直接返回
                # 一次性 JSON，绝不能把它伪装成「流式」，必须报明确错误。
                response = getattr(stream, "response", None)
                ctype = (
                    (response.headers.get("content-type") or "").lower()
                    if response is not None else ""
                )
                if ctype and "text/event-stream" not in ctype:
                    raise AIServiceError(
                        f"上游返回 Content-Type={ctype}，不是 SSE 流式响应（stream=true 未生效）",
                        "AI_STREAM_UNSUPPORTED",
                        "本项目不会把一次性响应伪装成流式。请确认服务端支持 "
                        "stream=true，或更换 OpenAI 兼容端点。",
                    )
                async for chunk in stream:
                    if not chunk.choices:
                        continue
                    delta = chunk.choices[0].delta.content
                    if delta:
                        produced = True
                        yield delta  # 真实流式：一块都不缓存
                if not produced:
                    raise AIServiceError(
                        "模型本次未返回任何可见文本（SSE 流正常结束但 content 为空）",
                        "AI_EMPTY_REPLY",
                        "可能是思考模式只返回 reasoning_content；请确认 "
                        f"{self.model_env_name} 是否为非思考模式模型，"
                        "或访问 /api/models 查看可用模型。",
                    )
                return
            except asyncio.CancelledError:
                # 插话取消：不在已取消的任务里 await，收尾交给 _cancel_active
                raise
            except AIServiceError as exc:
                if exc.code not in retryable or produced or attempt >= self.stream_retries:
                    raise
                last_error = exc
            except Exception as exc:  # noqa: BLE001
                # from None：避免原始异常链把请求头/密钥带进日志
                err = self._classify(exc)
                if err.code not in retryable or produced or attempt >= self.stream_retries:
                    raise err from None
                last_error = err
            finally:
                if stream is not None:
                    try:
                        await stream.close()
                    except BaseException:
                        pass
                try:
                    await client.close()
                except BaseException:
                    pass
                # SDK 不会替调用方关闭外部传入的 http_client
                try:
                    await http_client.aclose()
                except BaseException:
                    pass
            # 退避本身是取消点：用户在此期间插话仍能立刻取消
            log.warning("上游瞬时故障，第 %d/%d 次重试（%s）", attempt, self.stream_retries,
                        safe_text(str(last_error)))
            await asyncio.sleep(0.4 * attempt)

        raise last_error or AIServiceError(
            "重试后仍无法取得上游流式响应", "AI_UPSTREAM_ERROR", "请检查网络与服务商状态后重试。"
        )

    def _classify(self, exc: Exception) -> AIServiceError:
        """把 SDK 异常映射成用户可读的错误码 + 修复建议，消息一律脱敏。"""
        raw = safe_text(str(exc))
        low = raw.lower()
        status = getattr(exc, "status_code", None)
        name = type(exc).__name__

        if status == 401 or name == "AuthenticationError":
            return AIServiceError(
                f"API Key 无效或未授权（HTTP 401）：{raw}",
                "AI_AUTH_FAILED",
                f"请在项目根 .env 检查 {self.key_env_name} 是否填写正确、是否已激活，修改后重启服务。",
            )
        if status == 429 or name == "RateLimitError":
            return AIServiceError(
                f"请求过于频繁或达到并发上限（HTTP 429）：{raw}",
                "AI_RATE_LIMIT",
                f"请稍等几秒再发送，或降低并发；账户限额见 {self.provider_label} 平台。",
            )
        if status == 402 or "insufficient" in low or "balance" in low or "余额" in raw:
            return AIServiceError(
                f"账户余额不足（HTTP 402）：{raw}",
                "AI_INSUFFICIENT_BALANCE",
                f"请到 {self.provider_label} 平台充值，或换用有余额的 API Key。",
            )
        if status == 403 or name == "PermissionDeniedError":
            return AIServiceError(
                f"没有访问该模型的权限（HTTP 403）：{raw}",
                "AI_AUTH_FAILED",
                "请确认该 API Key 所属账户有权访问所配置的模型。",
            )
        if name == "APITimeoutError" or "timed out" in low or "timeout" in low:
            return AIServiceError(
                f"模型请求超时：{raw}",
                "AI_TIMEOUT",
                "请检查网络与代理设置；可在 .env 调大 AI_REQUEST_TIMEOUT_SECONDS 后重启。",
            )
        if name == "APIConnectionError" or "connection" in low or "connect" in low:
            return AIServiceError(
                f"无法连接模型服务：{raw}",
                "AI_CONNECTION_FAILED",
                "请检查网络与 .env 中的接口地址；若使用系统代理，可设 AI_TRUST_ENV_PROXY=true 让上游请求走代理。"
                "本项目默认直连以规避本机代理在插话取消后短暂拒连的问题。",
            )
        if status == 400 or name == "BadRequestError":
            if "1214" in raw or "messages 参数非法" in raw or "messages" in low and "invalid" in low:
                return AIServiceError(
                    f"上下文格式被上游拒绝（HTTP 400 / 1214）：{raw}",
                    "AI_BAD_MESSAGES",
                    "messages 至少需要一条 user 消息且不能为空；本项目已在 build_messages() 为主动发起场景补协议级触发消息。"
                    "若仍报错，请检查历史中是否存在空内容或非法角色，并查看服务端日志。",
                )
            return AIServiceError(
                f"请求被上游拒绝（HTTP 400）：{raw}",
                "AI_BAD_REQUEST",
                f"常见原因是模型名不存在。请访问 /api/models 查看可用模型；"
                f"可尝试 {self.model_hint}，修改 .env 的 {self.model_env_name} 后重启。",
            )
        if "sse" in low or "expecting value" in low or "stream" in low and "json" in low:
            return AIServiceError(
                f"上游未返回合法 SSE 流式响应：{raw}",
                "AI_STREAM_UNSUPPORTED",
                "本项目不会退化为「假流式」。请确认服务端支持 stream=true，或改用其他兼容端点。",
            )
        if status is not None and status >= 500:
            return AIServiceError(
                f"模型服务内部错误（HTTP {status}）：{raw}",
                "AI_UPSTREAM_5XX",
                f"这是上游暂时性故障，请稍后重试；若持续失败请查看 {self.provider_label} 服务状态。",
            )
        return AIServiceError(
            f"大模型 API 调用失败：{raw}",
            "AI_UPSTREAM_ERROR",
            "请查看服务端日志与 /api/health，确认配置、网络与账户状态。",
        )

    # ---------------- 明确标注的降级占位流（不伪装真实 AI） ----------------

    MOCK_DISCLAIMER = "【本地模拟 · 未调用真实模型】"

    def _mock_reply(self, ctx: ReplyContext) -> str:
        """降级占位文本：只回显输入 / 轮次 / 打断位置并说明边界。

        **原先按关键词拼装「看似智能答案」的规则逻辑已整体删除**，
        避免把固定回复伪装成真实 AI。真实路径完全走 _api_stream()。
        """
        topic = self._short(ctx.user_text, 24) or "（本轮无用户输入）"
        turns = sum(1 for h in ctx.history if h.get("role") == "user")

        if ctx.trigger == "greeting":
            return (
                f"{self.MOCK_DISCLAIMER} 会话已建立，但当前没有可用的 API Key，"
                "因此由本地降级流主动开场；下面这段不是大模型生成的内容。"
                "它按小块推送，用来验证 WebSocket 逐块传输、随时插话取消、"
                "已生成部分保留与历史持久化。你可以随时插话：旧回复会立即停下，"
                "已输出的部分会留在记录里并进入下一轮上下文。"
                f"在项目根 .env 填入 {self.key_env_name} 并重启服务后，"
                f"这里就会变成 {self.model} 的真实流式回复。"
            )
        if ctx.trigger == "idle":
            return (
                f"{self.MOCK_DISCLAIMER} 检测到你有一段时间没有输入，"
                "由本地降级流主动询问一句（非模型生成）：还在吗？"
                "需要我把说明压得更短，还是直接换个话题？"
                "一轮沉默只问一次；填入 API Key 后，此处会是模型的主动询问。"
            )
        if ctx.interrupted_content:
            anchor = ctx.interrupted_content[-16:].replace("\n", " ")
            return (
                f"{self.MOCK_DISCLAIMER} 收到插话，旧回复已被打断并停在「{anchor}」，"
                "已生成部分已保留在记录里，不会重复输出。"
                f"这是第 {turns + 1} 轮的降级占位文本，不是模型答案；"
                f"你本轮输入是「{topic}」。填入 {self.key_env_name} 后，"
                "模型会依据历史、被打断的位置与这句新输入续答。"
            )
        return (
            f"{self.MOCK_DISCLAIMER} 这是第 {turns + 1} 轮的本地降级占位流，"
            f"仅回显你的输入「{topic}」，不产生任何语义回答，也不调用外部 API。"
            "它的作用是让你能离线验证逐块显示、插话取消与持久化；"
            f"配置密钥后由 {self.model} 生成真实回复。"
        )

    async def _mock_stream(self, ctx: ReplyContext) -> AsyncGenerator[str, None]:
        """按 3 字符切块输出；每次 await asyncio.sleep 都是插话取消点。"""
        text = self._mock_reply(ctx)
        for i in range(0, len(text), 3):
            await asyncio.sleep(self.mock_delay)
            yield text[i : i + 3]
