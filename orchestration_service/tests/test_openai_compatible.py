# coding=utf-8
"""``OpenAICompatible`` 的网关兼容适配与作用域隔离测试。

该实现类合并了原先 ``ClaudeOpenAILike``（工具消息修复 / 显式缓存断点 /
Anthropic 风格 usage）与 ``GeminiOpenAILike``（``thinking_signature`` 捕获与回显）
的逻辑。本文件同时钉住两件事：

1. 合并后的适配行为仍然正确（Claude / Gemini）；
2. **作用域隔离**：非 Claude / 非 Gemini 的标准 OpenAI 兼容模型不受这些修补影响——
   消息格式化、请求参数、usage 解析与基类 ``OpenAIChat`` 完全一致；
   Claude / Gemini 修补按目标模型识别，也可用对应兼容开关显式覆盖。
"""

from __future__ import annotations

import os
import sys
from copy import deepcopy

import pytest

_SRC_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src"
)
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from agno.models.message import Message
from agno.models.openai.chat import OpenAIChat
from agno.models.openai.like import OpenAILike
from openai.types import CompletionUsage
from openai.types.chat import ChatCompletion, ChatCompletionChunk

from model_provider import OpenAICompatible


def _base_model() -> OpenAILike:
    """参照实现：``OpenAICompatible`` 的直接基类（未做任何修补）。"""
    return OpenAILike(id="deepseek-flash", max_tokens=128)


def _claude_model(**kwargs) -> OpenAICompatible:
    """Claude 模型（id 含 claude，自动启用 Claude 网关修补）。"""
    return OpenAICompatible(id="claude-test", max_tokens=128, **kwargs)


def _plain_model(**kwargs) -> OpenAICompatible:
    """标准 OpenAI 兼容模型（deepseek / kimi / glm 等，不应启用 Claude 修补）。"""
    return OpenAICompatible(id="deepseek-flash", max_tokens=128, **kwargs)


def _gemini_model(**kwargs) -> OpenAICompatible:
    """Gemini 模型自动启用思考链捕获与回显。"""
    return OpenAICompatible(id="gemini-test", max_tokens=128, **kwargs)


def test_invoke_methods_are_inherited_from_openai_chat() -> None:
    """四个 invoke 方法必须继承基类（异常翻译/规范化随之生效）。"""
    assert OpenAICompatible.invoke is OpenAIChat.invoke
    assert OpenAICompatible.ainvoke is OpenAIChat.ainvoke
    assert OpenAICompatible.invoke_stream is OpenAIChat.invoke_stream
    assert OpenAICompatible.ainvoke_stream is OpenAIChat.ainvoke_stream


# ---- Claude：工具调用修复 ----


def test_claude_format_all_messages_applies_tool_call_fixes() -> None:
    """基类规范化之后仍应用：空 name 工具调用剔除 + 对应 tool 结果配对保留。"""
    messages = [
        Message(role="system", content="sys"),
        Message(
            role="assistant",
            content="",
            tool_calls=[
                {
                    "id": "dup-id",
                    "type": "function",
                    "function": {"name": "", "arguments": "{}"},
                },
                {
                    "id": "dup-id",
                    "type": "function",
                    "function": {"name": "tool_a", "arguments": "{}"},
                },
            ],
        ),
        Message(
            role="tool",
            tool_call_id="dup-id",
            tool_call_name="tool_a",
            content="result",
        ),
    ]

    formatted = _claude_model()._format_all_messages(messages)

    assert [item["role"] for item in formatted] == ["system", "assistant", "tool"]
    assistant = formatted[1]
    assert len(assistant["tool_calls"]) == 1
    surviving_id = assistant["tool_calls"][0]["id"]
    assert assistant["tool_calls"][0]["function"]["name"] == "tool_a"
    # tool 结果必须与存活调用配对（不能被误删、也不能指向被丢弃的调用）。
    assert formatted[2]["tool_call_id"] == surviving_id


def test_claude_format_all_messages_renames_duplicate_tool_call_ids() -> None:
    """重复 tool_call id 在发送前被重命名，且 tool 结果跟随新 id。"""
    messages = [
        Message(
            role="assistant",
            content="",
            tool_calls=[
                {
                    "id": "same-id",
                    "type": "function",
                    "function": {"name": "tool_a", "arguments": "{}"},
                }
            ],
        ),
        Message(
            role="tool",
            tool_call_id="same-id",
            tool_call_name="tool_a",
            content="first",
        ),
        Message(
            role="assistant",
            content="",
            tool_calls=[
                {
                    "id": "same-id",
                    "type": "function",
                    "function": {"name": "tool_b", "arguments": "{}"},
                }
            ],
        ),
        Message(
            role="tool",
            tool_call_id="same-id",
            tool_call_name="tool_b",
            content="second",
        ),
    ]

    formatted = _claude_model()._format_all_messages(messages)
    call_ids = [
        item["tool_calls"][0]["id"]
        for item in formatted
        if item.get("tool_calls")
    ]
    result_ids = [
        item["tool_call_id"] for item in formatted if item.get("tool_call_id")
    ]

    assert len(call_ids) == 2
    assert len(set(call_ids)) == 2
    assert result_ids == call_ids


def test_claude_format_message_fills_empty_arguments() -> None:
    """空 arguments 补成 "{}"（Claude 的 tool_use.input 必填）。"""
    message = Message(
        role="assistant",
        content="",
        tool_calls=[
            {
                "id": "call-1",
                "type": "function",
                "function": {"name": "tool_a", "arguments": ""},
            }
        ],
    )

    formatted = _claude_model()._format_message(message)

    assert formatted["tool_calls"][0]["function"]["arguments"] == "{}"


# ---- Claude：显式缓存断点 ----


def _cache_breakpoints(formatted: list[dict]) -> list[tuple[int, int]]:
    """返回格式化消息中缓存断点的消息下标与内容块下标。"""
    positions = []
    for message_index, message in enumerate(formatted):
        content = message.get("content")
        if not isinstance(content, list):
            continue
        for block_index, block in enumerate(content):
            if isinstance(block, dict) and "cache_control" in block:
                positions.append((message_index, block_index))
    return positions


@pytest.mark.parametrize("system_count", [0, 1, 2, 5, 8])
def test_system_cache_marks_only_main_and_prefix_tail(system_count: int) -> None:
    """Claude 始终开启显式缓存：连续系统消息只保留首尾断点，单条消息不重复标记。"""
    messages = [
        Message(role="system", content=f"系统指令 {index}")
        for index in range(system_count)
    ]
    messages.extend(
        [
            Message(role="user", content="用户输入"),
            Message(role="assistant", content="助手回复"),
        ]
    )
    model = _claude_model()

    formatted = model._format_all_messages(messages)

    expected = []
    if system_count:
        expected = [(0, 0)]
        if system_count > 1:
            expected.append((system_count - 1, 0))
    assert _cache_breakpoints(formatted) == expected
    assert [message["role"] for message in formatted] == [
        message.role for message in messages
    ]
    assert formatted[-2]["content"] == "用户输入"
    assert formatted[-1]["content"] == "助手回复"


def test_system_cache_normalizes_content_blocks_without_mutating_input() -> None:
    """列表内容只标记首尾消息的末个文本块，清理旧断点且不修改源消息。"""
    messages = [
        Message(
            role="system",
            content=[
                {
                    "type": "text",
                    "text": "稳定指令上半段",
                    "cache_control": {"type": "ephemeral"},
                },
                {"type": "text", "text": "稳定指令下半段"},
            ],
        ),
        Message(
            role="system",
            content=[
                {
                    "type": "text",
                    "text": "可用智能体",
                    "cache_control": {"type": "ephemeral"},
                }
            ],
        ),
        Message(
            role="system",
            content=[
                {"type": "text", "text": "渠道指引"},
                {
                    "type": "text",
                    "text": "今天的日期",
                    "cache_control": {"type": "ephemeral", "ttl": "1h"},
                },
            ],
        ),
    ]
    original = deepcopy(messages)
    model = _claude_model()

    first = model._format_all_messages(messages)
    second = model._format_all_messages(messages)

    assert _cache_breakpoints(first) == [(0, 1), (2, 1)]
    assert first == second
    assert messages == original
    assert first[0]["content"] is not messages[0].content
    assert first[0]["content"][0] is not messages[0].content[0]
    assert first[2]["content"][-1]["cache_control"] == {"type": "ephemeral"}


def test_system_cache_stops_at_first_non_system_message() -> None:
    """对话中后续出现的系统消息不扩展前缀缓存断点预算。"""
    messages = [
        Message(role="system", content="主指令"),
        Message(role="system", content="渠道指引"),
        Message(role="user", content="第一轮输入"),
        Message(role="system", content="对话中的系统消息"),
        Message(role="user", content="第二轮输入"),
    ]
    model = _claude_model()

    formatted = model._format_all_messages(messages)

    assert _cache_breakpoints(formatted) == [(0, 0), (1, 0)]
    assert formatted[3]["content"] == "对话中的系统消息"


def test_system_cache_ignores_empty_content() -> None:
    """空系统消息不产生不可用的文本缓存断点。"""
    messages = [
        Message(role="system", content=""),
        Message(role="system", content="主指令"),
        Message(role="system", content=[]),
        Message(role="system", content="渠道指引"),
        Message(role="system", content=" "),
    ]
    model = _claude_model()

    formatted = model._format_all_messages(messages)

    assert _cache_breakpoints(formatted) == [(1, 0), (3, 0)]


def test_system_cache_keeps_main_breakpoint_when_tail_changes() -> None:
    """日期或渠道指引变化不改变稳定主指令的缓存内容块。"""
    model = _claude_model()
    first = model._format_all_messages(
        [
            Message(role="system", content="稳定主指令"),
            Message(role="system", content="今天是第一天"),
        ]
    )
    second = model._format_all_messages(
        [
            Message(role="system", content="稳定主指令"),
            Message(role="system", content="今天是第二天"),
        ]
    )

    assert first[0] == second[0]
    assert first[1] != second[1]
    assert _cache_breakpoints(first) == _cache_breakpoints(second) == [(0, 0), (1, 0)]


def test_system_and_tools_cache_use_at_most_three_breakpoints() -> None:
    """五条系统消息加工具缓存只占三个断点，工具打标策略保持不变。"""
    model = _claude_model(cache_tools=True)
    messages = [
        Message(role="system", content=f"系统指令 {index}") for index in range(5)
    ]
    tools = [
        {"type": "function", "function": {"name": "first_tool"}},
        {"type": "function", "function": {"name": "last_tool"}},
    ]

    formatted = model._format_all_messages(messages)
    params = model.get_request_params(tools=tools)
    cached_tools = [tool for tool in params["tools"] if "cache_control" in tool]

    assert len(_cache_breakpoints(formatted)) + len(cached_tools) == 3
    assert cached_tools == [params["tools"][-1]]
    assert "cache_control" not in params["tools"][0]
    # 不得就地污染调用方传入的工具定义（内置工具 dict 会被基类原样复用）。
    assert all("cache_control" not in tool for tool in tools)


# ---- 作用域隔离：非 Claude 模型不受影响 ----


def _mixed_messages() -> list[Message]:
    """覆盖 system / assistant(tool_call) / tool / user 的常规消息序列。"""
    return [
        Message(role="system", content="系统指令"),
        Message(role="user", content="用户输入"),
        Message(
            role="assistant",
            content="",
            tool_calls=[
                {
                    "id": "call-ok",
                    "type": "function",
                    "function": {"name": "tool_a", "arguments": '{"x": 1}'},
                }
            ],
        ),
        Message(
            role="tool",
            tool_call_id="call-ok",
            tool_call_name="tool_a",
            content="result",
        ),
    ]


def test_non_claude_formatting_matches_base_openai_like() -> None:
    """标准 OpenAI 兼容模型的消息格式化与基类逐字段一致。"""
    ours = _plain_model()._format_all_messages(_mixed_messages())
    base = _base_model()._format_all_messages(_mixed_messages())

    assert ours == base


def test_non_claude_has_no_cache_breakpoints() -> None:
    """非 Claude 模型即使有多条系统消息也不打缓存断点。"""
    formatted = _plain_model()._format_all_messages(
        [
            Message(role="system", content="主指令"),
            Message(role="system", content="渠道指引"),
            Message(role="user", content="用户输入"),
        ]
    )

    assert _cache_breakpoints(formatted) == []


def test_non_claude_request_params_match_base_openai_like() -> None:
    """标准 OpenAI 兼容模型的请求参数与基类一致（无额外参数）。"""
    ours = _plain_model().get_request_params()
    base = _base_model().get_request_params()

    assert ours == base
    assert "extra_body" not in ours


def test_non_claude_keeps_malformed_tool_calls() -> None:
    """非 Claude 模型不做丢弃/重命名：缺 name 与重复 id 原样保留（基类行为）。"""

    def _messages() -> list[Message]:
        return [
            Message(
                role="assistant",
                content="",
                tool_calls=[
                    {
                        "id": "dup-id",
                        "type": "function",
                        "function": {"name": "", "arguments": ""},
                    },
                    {
                        "id": "dup-id",
                        "type": "function",
                        "function": {"name": "tool_a", "arguments": "{}"},
                    },
                ],
            ),
            Message(
                role="tool",
                tool_call_id="dup-id",
                tool_call_name="tool_a",
                content="result",
            ),
        ]

    ours = _plain_model()._format_all_messages(_messages())
    base = _base_model()._format_all_messages(_messages())

    assert ours == base
    # 缺 name 的调用仍然保留，重复 id 没有被改写（两条仍相等）。
    assert ours[0]["tool_calls"][0]["function"]["name"] == ""
    ids = [tool_call["id"] for tool_call in ours[0]["tool_calls"]]
    assert len(ids) == 2
    assert ids[0] == ids[1]


def test_claude_compat_can_be_enabled_explicitly() -> None:
    """非标准命名的 Claude 模型可显式开启修补（claude_compat=True）。"""
    model = _plain_model(claude_compat=True)

    assert model._claude_patches_enabled is True


def test_claude_compat_can_be_disabled_explicitly() -> None:
    """显式关闭后，即使 id 含 claude 也不应用修补，回到基类行为。"""
    model = _claude_model(claude_compat=False)

    assert model._claude_patches_enabled is False


# ---- Gemini thinking_signature（仅目标模型启用兼容时生效）----


def _chat_completion(*, thinking_signature: str | None) -> ChatCompletion:
    message = {"role": "assistant", "content": "hi"}
    if thinking_signature is not None:
        message["thinking_signature"] = thinking_signature
    return ChatCompletion.model_validate(
        {
            "id": "chatcmpl-1",
            "object": "chat.completion",
            "created": 1700000000,
            "model": "gemini-test",
            "choices": [{"index": 0, "finish_reason": "stop", "message": message}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
        }
    )


def test_parse_provider_response_captures_thinking_signature() -> None:
    """非流式响应里的 thinking_signature 存入 provider_data。"""
    model_response = _gemini_model()._parse_provider_response(
        _chat_completion(thinking_signature="sig-1")
    )

    assert model_response.provider_data["thinking_signature"] == "sig-1"


def test_parse_provider_response_without_signature_keeps_provider_data_empty() -> None:
    """没有 thinking_signature 时不写入该字段（标准响应不受影响）。"""
    model_response = _gemini_model()._parse_provider_response(
        _chat_completion(thinking_signature=None)
    )

    assert "thinking_signature" not in (model_response.provider_data or {})


def test_non_claude_parse_response_matches_base_openai_like() -> None:
    """标准响应的解析结果与基类完全一致。"""
    response = _chat_completion(thinking_signature=None)

    assert _plain_model()._parse_provider_response(
        response
    ) == _base_model()._parse_provider_response(response)


def test_non_claude_parse_delta_matches_base_openai_like() -> None:
    """标准流式增量的解析结果与基类完全一致。"""
    delta = ChatCompletionChunk.model_validate(
        {
            "id": "chunk-1",
            "object": "chat.completion.chunk",
            "created": 1700000000,
            "model": "gemini-test",
            "choices": [{"index": 0, "delta": {"content": "hello"}}],
        }
    )

    assert _plain_model()._parse_provider_response_delta(
        delta
    ) == _base_model()._parse_provider_response_delta(delta)


def test_parse_provider_response_delta_captures_thinking_signature() -> None:
    """流式增量里的 thinking_signature 存入 provider_data。"""
    delta = ChatCompletionChunk.model_validate(
        {
            "id": "chunk-1",
            "object": "chat.completion.chunk",
            "created": 1700000000,
            "model": "gemini-test",
            "choices": [
                {"index": 0, "delta": {"content": "", "thinking_signature": "sig-2"}}
            ],
        }
    )

    model_response = _gemini_model()._parse_provider_response_delta(delta)

    assert model_response.provider_data["thinking_signature"] == "sig-2"


def test_format_message_echoes_thinking_signature_for_tool_calls() -> None:
    """带 tool_calls 的 assistant 消息回显 thinking_signature / reasoning_content。"""
    message = Message(
        role="assistant",
        content="",
        tool_calls=[
            {
                "id": "call-1",
                "type": "function",
                "function": {"name": "tool_a", "arguments": "{}"},
            }
        ],
        provider_data={
            "thinking_signature": "sig-3",
            "reasoning_content": "思考内容",
        },
    )

    formatted = _gemini_model()._format_message(message)

    assert formatted["thinking_signature"] == "sig-3"
    assert formatted["reasoning_content"] == "思考内容"


def test_format_message_does_not_echo_signature_without_tool_calls() -> None:
    """无 tool_calls 的 assistant 消息不追加 thinking_signature。"""
    message = Message(
        role="assistant",
        content="普通回复",
        provider_data={"thinking_signature": "sig-4"},
    )

    formatted = _gemini_model()._format_message(message)

    assert "thinking_signature" not in formatted


def test_format_message_without_provider_data_is_unchanged() -> None:
    """标准消息（无 provider_data）与基类格式化结果一致。"""
    message = Message(role="assistant", content="普通回复")

    ours = _plain_model()._format_message(message)
    base = _base_model()._format_message(message)

    assert ours == base


# ---- usage 解析：Claude 走 Anthropic 口径，其他走 agno 默认口径 ----


def _anthropic_usage() -> CompletionUsage:
    return CompletionUsage.model_validate(
        {
            "prompt_tokens": 100,
            "completion_tokens": 20,
            "total_tokens": 120,
            "cache_read_input_tokens": 30,
            "cache_creation_input_tokens": 10,
        }
    )


def test_claude_metrics_accumulate_anthropic_cache_tokens() -> None:
    """Claude 的 Anthropic 风格 usage 把缓存读写 token 计入输入量。"""
    metrics = _claude_model()._get_metrics(_anthropic_usage())

    assert metrics.cache_read_tokens == 30
    assert metrics.cache_write_tokens == 10
    assert metrics.input_tokens == 140
    assert metrics.output_tokens == 20
    assert metrics.total_tokens == 160


def test_non_claude_metrics_ignore_anthropic_cache_fields() -> None:
    """非 Claude 模型即使遇到同名额外字段也走默认口径，不会重复计数。"""
    metrics = _plain_model()._get_metrics(_anthropic_usage())

    assert metrics.cache_read_tokens == 0
    assert metrics.cache_write_tokens == 0
    assert metrics.input_tokens == 100
    assert metrics.total_tokens == 120


def test_non_claude_metrics_match_base_openai_like() -> None:
    """标准 OpenAI usage 的解析结果与基类一致。"""
    usage = CompletionUsage(prompt_tokens=10, completion_tokens=5, total_tokens=15)

    ours = _plain_model()._get_metrics(usage)
    base = _base_model()._get_metrics(usage)

    assert ours.input_tokens == base.input_tokens == 10
    assert ours.output_tokens == base.output_tokens == 5
    assert ours.total_tokens == base.total_tokens == 15


@pytest.mark.parametrize(
    "model_id", ["glm-5.2", "deepseek-flash", "kimi-k2.6", "gpt-5.4", "claude-test"]
)
def test_gemini_history_does_not_leak_to_other_models(model_id: str) -> None:
    """切换模型后不捕获或回显不属于目标模型的 Gemini 字段。"""
    model = OpenAICompatible(id=model_id)
    response = _chat_completion(thinking_signature="historical-signature")
    parsed = model._parse_provider_response(response)
    assert "thinking_signature" not in (parsed.provider_data or {})
    message = _mixed_messages()[2]
    message.provider_data = {
        "thinking_signature": "historical-signature",
        "reasoning_content": "旧版思考内容",
    }
    message.reasoning_content = "规范思考内容"
    formatted = model._format_all_messages([message])[0]
    assert "thinking_signature" not in formatted
    assert "reasoning_content" not in formatted


@pytest.mark.parametrize(
    ("model_id", "enabled"),
    [("custom-model", True), ("GEMINI-test", None), ("gemini-test", False)],
)
def test_gemini_compat_override(model_id: str, enabled: bool | None) -> None:
    """显式配置优先于模型名称，关闭时保持标准响应解析与格式化。"""
    model = OpenAICompatible(id=model_id, gemini_compat=enabled)
    parsed = model._parse_provider_response(
        _chat_completion(thinking_signature="signature")
    )
    message = Message(
        role="assistant",
        tool_calls=_mixed_messages()[2].tool_calls,
        provider_data={"thinking_signature": "signature"},
        reasoning_content="思考内容",
    )
    formatted = model._format_message(message)
    expected = enabled is not False
    assert ("thinking_signature" in (parsed.provider_data or {})) is expected
    assert ("thinking_signature" in formatted) is expected
    assert ("reasoning_content" in formatted) is expected


def test_gemini_echoes_canonical_reasoning_without_provider_data() -> None:
    """规范思考内容无需复制到 provider_data，也不会被旧字段覆盖。"""
    message = Message(role="assistant", reasoning_content="完整思考")
    assert _gemini_model()._format_message(message)["reasoning_content"] == "完整思考"
    message.provider_data = {"reasoning_content": "旧思考"}
    assert _gemini_model()._format_message(message)["reasoning_content"] == "完整思考"


@pytest.mark.parametrize("model_id", ["claude-test", "gemini-test", "glm-5.2"])
def test_tool_cache_requires_explicit_claude_opt_in(model_id: str) -> None:
    """默认不新增工具缓存，显式开启也仅影响 Claude。"""
    tools = [{"type": "function", "function": {"name": "tool_a"}}]
    model = OpenAICompatible(id=model_id)
    assert model.get_request_params(tools=tools)["tools"] == tools
    model.cache_tools = True
    cached = model.get_request_params(tools=tools)["tools"][0]
    assert ("cache_control" in cached) is model_id.startswith("claude")
    assert "cache_control" not in tools[0]


@pytest.mark.parametrize("body_field", ["extra_body", "request_params"])
@pytest.mark.parametrize(
    ("disable_thinking", "effort", "disabled"),
    [(None, "none", True), (False, "none", False), (True, "high", True)],
)
def test_thinking_switch_preserves_configuration(
    body_field: str, disable_thinking: bool | None, effort: str, disabled: bool
) -> None:
    """保留 none 关闭思考的约定，不覆盖额外配置或残留请求级开关。"""
    body = {"custom": {"values": [1]}}
    supplied = body if body_field == "extra_body" else {"extra_body": body}
    model = _plain_model(
        disable_thinking=disable_thinking,
        reasoning_effort=effort,
        **{body_field: supplied},
    )
    params = model.get_request_params()
    assert params["extra_body"]["custom"] == {"values": [1]}
    assert ("thinking" in params["extra_body"]) is disabled
    if disabled:
        assert params["extra_body"]["thinking"] == {"type": "disabled"}
    assert body == {"custom": {"values": [1]}}
    model.disable_thinking = False
    model.reasoning_effort = "high"
    assert "thinking" not in model.get_request_params()["extra_body"]
