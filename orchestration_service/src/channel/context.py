"""会话来源判定与渠道提示渲染。

渠道语义不落库：入口是否启用渠道语义完全由会话态原始字段（``trigger``、
``_session_extra_data.run_mode``）运行时推导。本轮原话的权威载体是
``_session_extra_data["user_input"]``（工作流每轮以本轮输入覆盖），本模块只做
启用判定，不在会话态另存原话副本，避免同一语义存在两份可能互相矛盾的数据。
"""

from __future__ import annotations

from typing import Any, Mapping

from channel.adapter import ChannelAdapter, get_adapter

# 渠道语义只在主编排轮启用：直连轮主 Agent 不参与编排。
_RUN_MODE_ORCHESTRATED = "orchestrated"


def resolve_channel_adapter(
    session_state: Mapping[str, Any] | None,
) -> ChannelAdapter | None:
    """按会话态找到本轮生效的渠道适配器（渠道判定的唯一来源）。

    会话态由框架递归合并，原始字段可能被请求方覆盖或来自旧版本，因此按不可信
    输入处理：字段缺失或形态不符时按未启用处理，不抛异常、不中断 run。

    Args:
        session_state: 本轮会话态。

    Returns:
        ChannelAdapter | None: 来源已注册适配器的编排轮返回该适配器；普通、未知及
        直连入口返回 None。
    """
    state: Mapping[str, Any] = session_state if isinstance(session_state, Mapping) else {}
    extra = state.get("_session_extra_data")
    run_mode = extra.get("run_mode") if isinstance(extra, Mapping) else None
    if run_mode != _RUN_MODE_ORCHESTRATED:
        return None
    return get_adapter(_as_text(state.get("trigger")))


def is_channel_entry_enabled(
    session_state: Mapping[str, Any] | None,
) -> bool:
    """按会话态判定本轮是否启用渠道语义（已注册 IM 的编排轮）。"""
    return resolve_channel_adapter(session_state) is not None


def _as_text(value: Any) -> str | None:
    """把文本类字段规范化为去空白文本；空值与空白串返回 None。"""
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def render_channel_context_block(
    adapter: ChannelAdapter,
    *,
    trigger_source: str | int | None,
    sender_email: str | None,
) -> str:
    """渲染 ``<channel_context>`` 渠道事实块。

    只放渠道事实：聊天类型 / 会话ID / 发送者邮箱。主 Agent 的用户 prompt 中位于
    ``<userinfo>`` 之后；意图子 Agent 输入中同样携带，供其理解触达语义。

    Args:
        adapter: 本轮渠道适配器，负责判定群聊或单聊。
        trigger_source: 会话触发来源标识（会话态 ``trigger_source``，JSON 数字群号
            可能是 int，内部统一规范化为文本）。
        sender_email: 发送者邮箱（来自 userinfo）。

    Returns:
        提示词片段。
    """
    # 会话态来自请求方 JSON，trigger_source 可能是数字群号（int），先入
    # 口规范化为文本，避免适配器按文本判定群聊时抛 AttributeError
    trigger_source = _as_text(trigger_source)
    if trigger_source:
        chat_type = "群聊" if adapter.is_group_chat(trigger_source) else "单聊"
        session_line = f"会话ID：{trigger_source}"
    else:
        chat_type = "未知"
        session_line = "会话ID：未知"
    email_line = f"发送者邮箱：{sender_email}" if sender_email else "发送者邮箱：未知"
    return "\n".join(
        [
            "<channel_context>",
            f"聊天类型：{chat_type}",
            session_line,
            email_line,
            "</channel_context>",
        ]
    )


def render_channel_guidance(adapter: ChannelAdapter) -> str:
    """渲染 IM 编排轮的通知渠道规则。

    Args:
        adapter: 本轮渠道适配器，提供默认触达渠道名。

    Returns:
        提示词片段。
    """
    return (
        f"当前会话来自 {adapter.label} 聊天：通知默认走 {adapter.label}，"
        "用户本轮明确指定的渠道优先。"
    )
