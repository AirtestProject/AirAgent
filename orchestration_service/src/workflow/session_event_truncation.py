# coding=utf-8
"""会话落库前的超长工具调用结果截断。

部分数字员工实现不合理，工具调用会返回极长的结果。``ToolCallCompleted`` /
``TeamToolCallCompleted`` 事件把同一份结果同时放在 ``tool.result`` 与顶层
``content``，随会话落库整体写入数据库，导致会话行膨胀、加载变慢。

本模块在落库边界提供纯函数门面：超过阈值的字符串被截断为“前 N 个字符 + 标记”，
并生成新的事件对象。调用方只把返回值写入数据库，原始事件对象保持不变——SSE
推送、Redis event_buffer 与工具真实返回值都不受影响。

当前只覆盖 workflow 会话落库。主 Agent 未开启 ``store_events``，其 agent session
不保存 events；AgentOS 注册的独立 agent（测试员工等）不属于本编排链路的落库目标。
若后续编排链路为任何 Agent 开启 ``store_events``，其落库路径必须复用
``truncate_tool_call_results_for_storage``，否则对应会话仍会写入完整超长结果。
"""

from __future__ import annotations

from dataclasses import replace
from typing import Any, NamedTuple

from agno.utils.log import log_warning

# 触发截断的字符数阈值。按 Unicode 字符计（``len(text)``），与需求确认口径一致。
MAX_TOOL_RESULT_CHARS = 1_000_000

# 截断后保留的原始字符数。
KEPT_TOOL_RESULT_CHARS = 100_000

# 截断标记。``]`` 前保留一个空格，与需求给定的格式逐字一致。
_TRUNCATION_MARKER_TEMPLATE = "[长文本被截断 (原文{size_mb:.2f}MB) ]"

# 需要截断的事件类型（按事件 ``event`` 字段值匹配）。
_TRUNCATABLE_EVENT_VALUES = frozenset({"ToolCallCompleted", "TeamToolCallCompleted"})


class _Truncation(NamedTuple):
    """单个字段的截断结果。"""

    text: str
    original_chars: int
    original_mb: float


def _mb_of(text: str) -> float:
    """按 UTF-8 字节数计算文本的 MB 大小。"""
    return len(text.encode("utf-8")) / (1024 * 1024)


def _truncate_text(value: Any) -> _Truncation | None:
    """按阈值截断单个字段。

    Args:
        value: 待检查的字段值。非字符串原样跳过。

    Returns:
        超过阈值时返回截断结果；未超过或不是字符串时返回 None。
    """
    if not isinstance(value, str) or len(value) <= MAX_TOOL_RESULT_CHARS:
        return None
    size_mb = _mb_of(value)
    marker = _TRUNCATION_MARKER_TEMPLATE.format(size_mb=size_mb)
    return _Truncation(
        text=f"{value[:KEPT_TOOL_RESULT_CHARS]}{marker}",
        original_chars=len(value),
        original_mb=size_mb,
    )


def _log_truncation(
    event: Any,
    *,
    session_id: str | None,
    tool_name: Any,
    field_name: str,
    truncation: _Truncation,
) -> None:
    """记录一次字段截断，便于定位异常数字员工。"""
    log_warning(
        "tool call result truncated for session storage: "
        f"session_id={session_id} run_id={getattr(event, 'run_id', None)} "
        f"tool={tool_name} field={field_name} "
        f"original_chars={truncation.original_chars} "
        f"original_mb={truncation.original_mb:.2f}"
    )


def _truncate_event(event: Any, *, session_id: str | None) -> Any:
    """截断单个事件；未命中时返回原对象，命中时返回副本。"""
    if getattr(event, "event", None) not in _TRUNCATABLE_EVENT_VALUES:
        return event

    tool = getattr(event, "tool", None)
    result_truncation = _truncate_text(getattr(tool, "result", None))
    content_truncation = _truncate_text(getattr(event, "content", None))
    if result_truncation is None and content_truncation is None:
        return event

    try:
        changes: dict[str, Any] = {}
        if result_truncation is not None:
            changes["tool"] = replace(tool, result=result_truncation.text)
        if content_truncation is not None:
            changes["content"] = content_truncation.text
        truncated_event = replace(event, **changes)
        # 真实流序号不是 dataclass 字段，replace 不会复制；落库回放必须保留。
        event_index = getattr(event, "event_index", None)
        if event_index is not None:
            truncated_event.event_index = event_index
    except TypeError:
        # 非 dataclass 事件（理论上不会出现）：放弃截断，避免阻断落库。
        return event

    tool_name = getattr(tool, "tool_name", None)
    if result_truncation is not None:
        _log_truncation(
            event,
            session_id=session_id,
            tool_name=tool_name,
            field_name="tool.result",
            truncation=result_truncation,
        )
    if content_truncation is not None:
        _log_truncation(
            event,
            session_id=session_id,
            tool_name=tool_name,
            field_name="content",
            truncation=content_truncation,
        )
    return truncated_event


def truncate_tool_call_results_for_storage(
    events: list[Any], *, session_id: str | None = None
) -> list[Any]:
    """返回用于落库的事件列表，超长工具调用结果已截断。

    只处理 ``ToolCallCompleted`` / ``TeamToolCallCompleted`` 的 ``tool.result``
    与顶层 ``content``；两个字段独立判定。原始事件对象不被修改。

    Args:
        events: 待落库的事件列表。
        session_id: 会话 id，仅用于日志定位。

    Returns:
        新的列表。命中截断的事件是新副本，未命中的元素保持原引用。
    """
    return [_truncate_event(event, session_id=session_id) for event in events]
