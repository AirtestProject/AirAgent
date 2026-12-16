# coding=utf-8
"""OpenAI 兼容模型实现，内置网关侧的兼容适配。

`OpenAICompatible` 是项目内接 OpenAI 兼容网关的统一实现类，合并了原先三个
实现类的职责与修补：

- **通用 OpenAI 兼容**：``disable_thinking`` 通过 ``extra_body`` 关闭思考模式；
- **Claude 网关适配**（原 ``ClaudeOpenAILike``）：工具消息修复、显式缓存断点、
  Anthropic 风格 usage 解析；
- **Gemini 思考链适配**（原 ``GeminiOpenAILike``）：``thinking_signature`` /
  ``reasoning_content`` 的捕获与回显；
- **deepseek 适配**：关闭原生 ``json_schema`` 结构化输出（见 ``__post_init__``）。

**作用域隔离（必须保持）**：合并不能让 Claude/Gemini 的修补影响标准 OpenAI 兼容模型。

- Claude 修补（工具消息修复、去重、Anthropic 风格 usage、显式缓存断点）由
  ``claude_compat`` 控制，缺省按模型标识自动识别（id 含 ``claude``），也可以显式开关；
  关闭时这些钩子直接返回基类结果，逐字节等价于 ``OpenAIChat``。
- Gemini 修补由 ``gemini_compat`` 控制，缺省按模型标识识别，避免切换模型后把历史
  签名发给不支持它的模型；思考内容优先读取 agno 的规范消息字段。
- ``reasoning_effort="none"`` 或显式 ``disable_thinking=True`` 会关闭思考；
  Claude 系统缓存随兼容开关生效，工具缓存需显式设置 ``cache_tools=True``。

工具调用修复（Claude 经网关转发到 Anthropic 格式时会校验）：

1. ``tool_use.input: Field required``：空 ``arguments`` 补成 ``"{}"``；
2. ``tool_use ids must be unique``：发送前重命名重复的 tool_call id，并让对应的
   tool 结果跟随重命名；
3. ``unexpected tool_use_id in tool_result``：丢掉 name 缺失而被剔除的 tool_call
   所对应的孤儿 tool 结果。
"""

import json
import uuid
from copy import deepcopy
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

from agno.metrics import MessageMetrics
from agno.models.message import Message
from agno.models.openai.like import OpenAILike
from agno.models.response import ModelResponse
from agno.utils.log import log_debug, log_warning
from openai.types import CompletionUsage
from openai.types.chat import ChatCompletion, ChatCompletionChunk

from mixin.response_stream_mixin import ResponseStreamMixin

#: 格式化中间态标记：本批被丢弃的 tool_call id，供孤儿 tool 结果清理使用。
#: 发送前一定会被 ``_remove_orphaned_tool_results`` 移除，不会出现在请求体里。
_DROPPED_TOOL_IDS = "_dropped_tool_ids"

#: Gemini 思考链在 provider_data 中的字段名。
_THINKING_SIGNATURE = "thinking_signature"
_REASONING_CONTENT = "reasoning_content"


@dataclass
class OpenAICompatible(ResponseStreamMixin, OpenAILike):
    """OpenAI 兼容模型实现（含网关侧的 Claude / Gemini / deepseek 兼容适配）。"""

    id: str = "model-id"
    name: str = "OpenAICompatible"
    api_key: Optional[str] = None

    disable_thinking: bool | None = None
    #: Claude 网关适配开关（工具消息修复 / 去重 / Anthropic 风格 usage / 显式缓存断点）。
    #: None 表示按模型标识自动识别（id 含 ``claude``，不区分大小写）；显式 False 可
    #: 让非标准命名的 Claude 模型也回到标准 OpenAI 行为。
    claude_compat: bool | None = None
    gemini_compat: bool | None = None
    cache_tools: bool = False

    def __post_init__(self) -> None:
        super().__post_init__()
        # deepseek 系列不支持 OpenAI 原生 json_schema 结构化输出，必须回退到提示词方式。
        # 模型实现统一到本类后在此集中处理（只按上游模型标识判定，与接入地址无关）。
        if self.id.startswith("deepseek"):
            self.supports_native_structured_outputs = False

    @property
    def _claude_patches_enabled(self) -> bool:
        """是否启用 Claude 网关修补（显式配置优先，缺省按模型标识识别）。"""
        if self.claude_compat is not None:
            return self.claude_compat
        return "claude" in self.id.lower()

    @property
    def _gemini_patches_enabled(self) -> bool:
        """是否启用 Gemini 思考链适配，显式配置优先于模型标识识别。"""
        if self.gemini_compat is not None:
            return self.gemini_compat
        return "gemini" in self.id.lower()

    def get_request_params(
        self,
        response_format=None,
        tools=None,
        tool_choice=None,
        run_response=None,
    ) -> Dict[str, Any]:
        """构造独立请求参数，按需关闭思考并添加 Claude 工具缓存断点。"""
        request_params = super().get_request_params(
            response_format, tools, tool_choice, run_response
        )
        if (
            self.disable_thinking is None
            and self.reasoning_effort == "none"
        ) or self.disable_thinking:
            request_params["extra_body"] = {
                **(request_params.get("extra_body") or {}),
                "thinking": {"type": "disabled"},
            }

        if (
            self._claude_patches_enabled
            and self.cache_tools
            and request_params.get("tools")
        ):
            # Claude 显式缓存：工具缓存只标记最后一个定义——缓存前缀按数组顺序匹配，
            # 打在多处会浪费 Claude 最多四个断点的预算。
            # 替换而非就地修改：基类对 dict 形态的内置工具直接复用调用方对象，
            # 就地写入 cache_control 会污染共享的 tool 定义（进而影响其他模型/请求）。
            tool_definitions = list(request_params["tools"])
            tool_definitions[-1] = {
                **tool_definitions[-1],
                "cache_control": {"type": "ephemeral"},
            }
            request_params["tools"] = tool_definitions

        return request_params

    # ---- 响应解析：捕获 Gemini 思考链签名 ----

    def _parse_provider_response(
        self,
        response: ChatCompletion,
        response_format: Optional[Any] = None,
    ) -> ModelResponse:
        """解析非流式响应，并把 Gemini 返回的 ``thinking_signature`` 存入 provider_data。"""
        model_response = super()._parse_provider_response(response, response_format)

        if not self._gemini_patches_enabled or not response.choices:
            return model_response
        response_message = response.choices[0].message
        _capture_thinking_signature(
            model_response, getattr(response_message, "model_extra", None)
        )
        return model_response

    def _parse_provider_response_delta(
        self, response_delta: ChatCompletionChunk
    ) -> ModelResponse:
        """解析流式增量，并把 Gemini 返回的 ``thinking_signature`` 存入 provider_data。"""
        model_response = super()._parse_provider_response_delta(response_delta)

        if not self._gemini_patches_enabled or not response_delta.choices:
            return model_response
        choice_delta = response_delta.choices[0].delta
        _capture_thinking_signature(
            model_response, getattr(choice_delta, "model_extra", None)
        )
        return model_response

    # ---- 消息格式化：工具调用修复 + 思考链回显 ----

    def _format_message(
        self, message: Message, compress_tool_results: bool = False
    ) -> Dict[str, Any]:
        """按当前目标模型的能力修复工具调用或回显 Gemini 思考链字段。"""
        message_dict = super()._format_message(message, compress_tool_results)
        if self._claude_patches_enabled:
            message_dict = self._normalize_tool_calls(message_dict)
        if self._gemini_patches_enabled:
            self._echo_reasoning_fields(message, message_dict)
        return message_dict

    def _format_all_messages(
        self, messages: List[Message], compress_tool_results: bool = False
    ) -> List[Dict[str, Any]]:
        """在 agno 基类格式化结果上应用 Claude 修补（非 Claude 模型不受影响）。

        agno 3.1.2 的 ``OpenAIChat`` 四个 invoke 方法都经本方法格式化消息，因此只需
        覆写这一处即可，同时保留基类的 ``normalize_tool_messages`` /
        ``reformat_tool_call_ids`` 与异常翻译（``RateLimitError`` / ``APIStatusError``
        → ``ModelProviderError``），使 ``FallbackConfig``、模型层重试与上下文超限恢复
        继续生效。升级 agno 时只需对照本方法与 ``_format_message``。

        作用域：工具消息修复、tool_call id 去重与显式缓存断点只在 Claude 模型上执行。
        因此标准 OpenAI 兼容模型拿到的消息列表与基类逐字段一致。

        Args:
            messages: 待格式化的消息列表。
            compress_tool_results: 是否使用压缩后的工具结果内容。

        Returns:
            可直接发送给 OpenAI 兼容接口的消息字典列表。
        """
        formatted = super()._format_all_messages(messages, compress_tool_results)
        if self._claude_patches_enabled:
            # 去重会就地改写 tool_call id：多调用消息先深拷贝，避免改动基类格式化结果中
            # 仍引用的源 Message 对象。
            for fmt_msg in formatted:
                tool_calls = fmt_msg.get("tool_calls")
                if tool_calls and len(tool_calls) > 1:
                    fmt_msg["tool_calls"] = [deepcopy(tc) for tc in tool_calls]

            formatted = self._remove_orphaned_tool_results(formatted)
            self._apply_system_cache_breakpoints(formatted)
            formatted = self._deduplicate_tool_ids(formatted)

        return formatted

    def _normalize_tool_calls(
        self, message_dict: Dict[str, Any]
    ) -> Dict[str, Any]:
        """规范 assistant 消息的 ``tool_calls``。

        - name 缺失的调用直接丢弃（Anthropic 会以 400 拒绝），并记录其 id 供后续
          清理孤儿 tool 结果；
        - ``arguments`` 为空时补 ``"{}"``（``tool_use.input`` 必填），dict 形态的
          参数序列化为 JSON 字符串。

        Args:
            message_dict: 基类格式化后的单条消息。

        Returns:
            修改后的消息字典（无有效 tool_call 时移除 ``tool_calls`` 键）。
        """
        tool_calls = message_dict.get("tool_calls")
        if not tool_calls:
            return message_dict

        valid_tool_calls: List[Dict[str, Any]] = []
        for tool_call in tool_calls:
            function = tool_call.get("function", {})
            if not function.get("name"):
                log_warning(
                    f"丢弃缺少 name 的 tool_call（id={tool_call.get('id')}）"
                )
                message_dict.setdefault(_DROPPED_TOOL_IDS, set()).add(
                    tool_call.get("id")
                )
                continue

            arguments = function.get("arguments")
            if not arguments:
                function["arguments"] = "{}"
            elif isinstance(arguments, dict):
                function["arguments"] = json.dumps(arguments)

            valid_tool_calls.append(tool_call)

        if valid_tool_calls:
            message_dict["tool_calls"] = valid_tool_calls
        else:
            # 空列表同样会被部分后端拒绝，直接去掉该键。
            message_dict.pop("tool_calls", None)
        return message_dict

    @staticmethod
    def _echo_reasoning_fields(
        message: Message, message_dict: Dict[str, Any]
    ) -> None:
        """把规范消息字段及旧 provider_data 中的思考链回显到 assistant 消息。

        Gemini 3.x thinking 模型在带 tool_calls 的 assistant 消息上要求回传
        ``thinking_signature``，否则下一次请求返回 400；部分网关还要求
        ``reasoning_content``。字段不存在时不改变消息（对其他实现是幂等的）。

        Args:
            message: 源消息，优先读取规范思考内容字段，兼容旧 provider_data。
            message_dict: 基类格式化后的消息字典（就地补充字段）。
        """
        if message.role != "assistant":
            return
        provider_data = message.provider_data or {}

        if message.tool_calls and _THINKING_SIGNATURE in provider_data:
            message_dict[_THINKING_SIGNATURE] = provider_data[_THINKING_SIGNATURE]
        reasoning_content = message.reasoning_content
        if reasoning_content is None:
            reasoning_content = provider_data.get(_REASONING_CONTENT)
        if reasoning_content is not None:
            message_dict[_REASONING_CONTENT] = reasoning_content

    @staticmethod
    def _remove_orphaned_tool_results(
        formatted: List[Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        """删除引用了已丢弃 tool_call 的 tool 结果消息。

        同时清掉内部标记 ``_dropped_tool_ids``，保证它不会进入请求体。

        Args:
            formatted: 已格式化的消息字典列表。

        Returns:
            清理后的消息列表。
        """
        valid_ids: set = set()
        dropped_ids: set = set()
        for message_dict in formatted:
            for tool_call in message_dict.get("tool_calls") or []:
                if tool_call.get("id"):
                    valid_ids.add(tool_call["id"])
            for dropped_id in message_dict.pop(_DROPPED_TOOL_IDS, set()):
                dropped_ids.add(dropped_id)

        if not dropped_ids:
            return formatted

        cleaned: List[Dict[str, Any]] = []
        for message_dict in formatted:
            tool_call_id = message_dict.get("tool_call_id")
            if (
                tool_call_id
                and tool_call_id in dropped_ids
                and tool_call_id not in valid_ids
            ):
                log_warning(
                    f"移除孤儿 tool 结果（tool_call_id={tool_call_id}）"
                )
                continue
            cleaned.append(message_dict)
        return cleaned

    @staticmethod
    def _deduplicate_tool_ids(
        formatted: List[Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        """保证 tool_call id 唯一，并让 tool 结果跟随被重命名的那次调用。

        按出现顺序把第 k 次同 id 调用与第 k 条同 id 的 tool 结果配对：重复调用
        （k >= 1）改名为新 id 后，只把对应的第 k 条结果改成新 id。不能简单地
        "遇到重复就取该 id 的第一条结果"——那会把第二次调用的结果错配给第一次。

        Args:
            formatted: 已格式化的消息字典列表（会被就地修改）。

        Returns:
            同一个列表（id 已去重、结果已跟随重命名）。
        """
        occurrences: Dict[str, int] = {}
        renames: List[tuple[str, int, str]] = []  # (old_id, occurrence, new_id)

        for message_dict in formatted:
            for tool_call in message_dict.get("tool_calls") or []:
                old_id = tool_call.get("id")
                if not old_id:
                    continue
                occurrence = occurrences.get(old_id, 0)
                occurrences[old_id] = occurrence + 1
                if occurrence:
                    new_id = f"call_{uuid.uuid4().hex[:24]}"
                    tool_call["id"] = new_id
                    renames.append((old_id, occurrence, new_id))
                    log_debug(
                        f"重命名重复 tool_call id：{old_id} -> {new_id}"
                        f"（第 {occurrence + 1} 次出现）"
                    )

        if not renames:
            return formatted

        result_indices: Dict[str, List[int]] = {}
        for index, message_dict in enumerate(formatted):
            tool_call_id = message_dict.get("tool_call_id")
            if tool_call_id:
                result_indices.setdefault(tool_call_id, []).append(index)

        for old_id, occurrence, new_id in renames:
            indices = result_indices.get(old_id, [])
            if occurrence < len(indices):
                formatted[indices[occurrence]]["tool_call_id"] = new_id

        return formatted

    def _apply_system_cache_breakpoints(
        self, formatted: List[Dict[str, Any]]
    ) -> None:
        """规范化开头连续系统消息的缓存断点，原地更新格式化副本。

        Claude 模型始终开启显式缓存（无开关），本方法只在 ``_format_all_messages`` 的
        Claude 分支被调用。相比逐条打标，首尾两个断点不会随渠道或能力声明增多而突破
        缓存预算；相比只标记尾部，额外保留稳定主指令的独立缓存边界。列表内容先复制，
        再清理旧断点，避免修改原始消息或让历史标记占用额外预算。

        Args:
            formatted: 基类已格式化的消息列表，仅处理开头连续的系统消息。
        """
        cacheable_tails: List[Dict[str, Any]] = []
        for message_dict in formatted:
            if message_dict.get("role") != "system":
                break
            content = message_dict.get("content")
            if isinstance(content, str):
                if not content.strip():
                    continue
                content = [{"type": "text", "text": content}]
            elif isinstance(content, list):
                content = deepcopy(content)
            else:
                continue
            message_dict["content"] = content

            last_text_block = None
            for block in content:
                if not isinstance(block, dict):
                    continue
                block.pop("cache_control", None)
                text = block.get("text")
                if (
                    block.get("type") == "text"
                    and isinstance(text, str)
                    and text.strip()
                ):
                    last_text_block = block
            if last_text_block is not None:
                cacheable_tails.append(last_text_block)

        if cacheable_tails:
            for block in (cacheable_tails[0], cacheable_tails[-1]):
                block["cache_control"] = {"type": "ephemeral"}

    # ---- 指标解析：兼容 Anthropic 风格的缓存字段 ----

    def _get_metrics(self, response_usage: CompletionUsage) -> MessageMetrics:
        """解析 usage；仅 Claude 模型按 Anthropic 口径累加缓存 token。

        Claude 经网关返回的 ``prompt_tokens`` 不含缓存命中/写入部分，缓存在
        ``cache_read_input_tokens`` / ``cache_creation_input_tokens`` 两个额外字段里，
        必须单独累加才能得到真实输入量。非 Claude 模型一律走 agno 默认口径——标准
        OpenAI 兼容实现即便返回同名额外字段，``prompt_tokens`` 也已包含缓存部分，
        按 Anthropic 口径累加会重复计数。

        Args:
            response_usage: 上游返回的 usage。

        Returns:
            解析后的 MessageMetrics。
        """
        if self._claude_patches_enabled:
            cache_read_tokens = getattr(
                response_usage, "cache_read_input_tokens", None
            )
            cache_write_tokens = getattr(
                response_usage, "cache_creation_input_tokens", None
            )
            if cache_read_tokens is not None or cache_write_tokens is not None:
                metrics = MessageMetrics()
                metrics.cache_read_tokens = cache_read_tokens or 0
                metrics.cache_write_tokens = cache_write_tokens or 0
                metrics.input_tokens = (
                    metrics.cache_read_tokens
                    + metrics.cache_write_tokens
                    + (response_usage.prompt_tokens or 0)
                )
                metrics.output_tokens = response_usage.completion_tokens or 0
                metrics.total_tokens = metrics.input_tokens + metrics.output_tokens
                return metrics

        return super()._get_metrics(response_usage)


def _capture_thinking_signature(
    model_response: ModelResponse, model_extra: Optional[Dict[str, Any]]
) -> None:
    """把响应中的 ``thinking_signature`` 写入 provider_data（不存在时不改动）。

    Args:
        model_response: 待补充的模型响应。
        model_extra: 响应消息/增量上的额外字段。
    """
    if not model_extra:
        return
    thinking_signature = model_extra.get(_THINKING_SIGNATURE)
    if not thinking_signature:
        return
    if model_response.provider_data is None:
        model_response.provider_data = {}
    model_response.provider_data[_THINKING_SIGNATURE] = thinking_signature
