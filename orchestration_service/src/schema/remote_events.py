# coding=utf-8
"""远程事件的载荷、还原和来源契约，供执行、存储与计费共同使用。"""

import json
import time
from dataclasses import dataclass
from typing import Any

from agno.run.agent import CustomEvent
from agno.utils.log import log_warning


_REMOTE_CUSTOM_EVENT_KEYS = {"event", "payload"}
REMOTE_FORWARDED_ATTR = "_remote_forwarded"


def mark_remote_forwarded(event: Any) -> None:
    """在交付前标记远程事件，供本地计费排除已由远端通道采集的请求。

    标记不属于 dataclass 声明字段，不进入 SSE 或持久化载荷。
    对象不可写时仅告警，不影响事件交付。
    """
    try:
        setattr(event, REMOTE_FORWARDED_ATTR, True)
    except Exception as exc:
        log_warning(
            f"远程事件来源标记失败（该事件可能被本地采集器重复记账）: "
            f"{type(exc).__name__}: {exc}"
        )


def is_remote_forwarded(event: Any) -> bool:
    """返回事件是否显式标记为远程转发；无法读取时按本地事件处理。

    只接受 True，避免动态替身的任意真值属性导致本地请求被漏采。
    """
    try:
        return getattr(event, REMOTE_FORWARDED_ATTR, None) is True
    except Exception:
        return False


@dataclass
class RemoteCustomEvent(CustomEvent):
    event_name: str = ""
    custom_event: str = ""
    payload: Any = None


def parse_remote_custom_event_content(content: Any) -> tuple[str, Any] | None:
    """解析远程自定义事件的 content 协议。

    Args:
        content: 远程 ``CustomEvent.content`` 字段值。

    Returns:
        当 content 是严格符合 ``{"event": str, "payload": Any}`` 的
        JSON 字符串时，返回事件名和 payload；否则返回 ``None``。
    """
    if not isinstance(content, str) or not content:
        return None

    try:
        data = json.loads(content)
    except (json.JSONDecodeError, TypeError, ValueError):
        return None

    if not isinstance(data, dict) or set(data.keys()) != _REMOTE_CUSTOM_EVENT_KEYS:
        return None

    event_name = data.get("event")
    if not isinstance(event_name, str) or not event_name:
        return None

    return event_name, data.get("payload")


def normalize_remote_custom_event(event: Any) -> Any:
    """将符合远程协议的 ``CustomEvent`` 标准化为 ``RemoteCustomEvent``。

    Args:
        event: 远程 runnable 事件流中的事件对象。

    Returns:
        符合协议时返回 ``RemoteCustomEvent``；否则返回原事件对象。
    """
    if isinstance(event, RemoteCustomEvent):
        return event

    parsed = parse_remote_custom_event_content(getattr(event, "content", None))
    if parsed is None:
        return event

    event_name, payload = parsed
    return _build_remote_custom_event(
        source=event,
        event_name=event_name,
        payload=payload,
    )


def restore_remote_custom_event_for_storage(event: Any) -> Any:
    """在持久化前恢复可能退化为通用 ``CustomEvent`` 的远程事件。

    Args:
        event: ``WorkflowRunOutput.events`` 中的事件对象。

    Returns:
        可安全序列化并保留显式字段的远程自定义事件；不匹配时返回原对象。
    """
    normalized = normalize_remote_custom_event(event)
    if isinstance(normalized, RemoteCustomEvent):
        return normalized

    if getattr(event, "event", None) != "CustomEvent":
        return event

    event_name = getattr(event, "event_name", None)
    if not isinstance(event_name, str) or not event_name:
        return event

    payload = getattr(event, "payload", None)
    content = getattr(event, "content", None)
    if parse_remote_custom_event_content(content) is None:
        content = json.dumps(
            {"event": event_name, "payload": payload},
            ensure_ascii=False,
            separators=(",", ":"),
        )

    return _build_remote_custom_event(
        source=event,
        event_name=event_name,
        payload=payload,
    )


def _build_remote_custom_event(
    *,
    source: Any,
    event_name: str,
    payload: Any,
) -> RemoteCustomEvent:
    """基于原始事件构造保留运行时元数据的 ``RemoteCustomEvent``。"""
    return RemoteCustomEvent(
        created_at=getattr(source, "created_at", int(time.time())),
        agent_id=getattr(source, "agent_id", "") or "",
        agent_name=getattr(source, "agent_name", "") or "",
        run_id=getattr(source, "run_id", None),
        parent_run_id=getattr(source, "parent_run_id", None),
        session_id=getattr(source, "session_id", None),
        workflow_id=getattr(source, "workflow_id", None),
        workflow_run_id=getattr(source, "workflow_run_id", None),
        step_id=getattr(source, "step_id", None),
        step_name=getattr(source, "step_name", None),
        step_index=getattr(source, "step_index", None),
        tool_call_id=getattr(source, "tool_call_id", None),
        event_name=event_name,
        custom_event=event_name,
        payload=payload,
    )
