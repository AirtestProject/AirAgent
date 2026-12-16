"""限制事件展示字段的体积，保留运行状态使用的原对象。"""

import re
from copy import copy
from typing import Any, TypeVar

from agno.utils.log import log_warning

from redis_event_buffer import NEVER_TRUNCATE_EVENT_TYPES
from schema.remote_events import is_remote_forwarded
from settings import get_settings

__all__ = ["truncate_event_content"]

_Event = TypeVar("_Event")
_MARKER = re.compile(r"\[已截断，原文[0-9]+字节\]\Z")

_REMOTE_SHARED_STRIP = (("model_provider_data", None), ("additional_input", None))
_REMOTE_STRIP = {
    "WorkflowCompleted": (
        ("step_executor_runs", list), ("step_results", list),
        ("step_requirements", list), ("run_output", None),
    ),
    "StepCompleted": (("step_response.steps", None),),
    "LoopIterationCompleted": (("iteration_results", list),),
    "LoopExecutionCompleted": (("all_results", list),),
    "ParallelExecutionCompleted": (("step_results", list),),
    "ConditionExecutionCompleted": (("step_results", list),),
    "RouterExecutionCompleted": (("step_results", list),),
    "StepsExecutionCompleted": (("step_results", list),),
    "TeamRunCompleted": (("member_responses", list),),
}

_REASONING_AND_CONTENT = (("reasoning_content", 1, True), ("content", 2, False))
_TOOL_CONTENT = (("tool.result", 1, True), ("content", 1, True))
_CONTENT_FIELDS = {
    "RunContent": _REASONING_AND_CONTENT,
    "TeamRunContent": _REASONING_AND_CONTENT,
    "RunIntermediateContent": _REASONING_AND_CONTENT,
    "RunCompleted": _REASONING_AND_CONTENT,
    "TeamRunCompleted": _REASONING_AND_CONTENT,
    "ReasoningStep": _REASONING_AND_CONTENT,
    "ReasoningCompleted": _REASONING_AND_CONTENT,
    "ToolCallCompleted": _TOOL_CONTENT,
    "TeamToolCallCompleted": _TOOL_CONTENT,
    "StepCompleted": (("step_response.content", 2, False), ("content", 2, False)),
    "WorkflowCompleted": (("content", 2, False),),
    "WorkflowAgentCompleted": (("content", 2, False),),
}


def _read_field(event: Any, path: str) -> Any:
    """读取展示字段，缺少字段或嵌套对象时返回 None。"""
    root, _, leaf = path.partition(".")
    value = getattr(event, root, None)
    if leaf and isinstance(value, dict):
        return value.get(leaf)
    return getattr(value, leaf, None) if leaf else value


def _truncate_text(value: str, limit: int) -> tuple[str, int] | None:
    """返回 UTF-8 前缀及原文字节数，未超限或已有标记时返回 None。"""
    if value.endswith("字节]") and _MARKER.search(value, max(0, len(value) - 64)):
        return None
    ascii_only = value.isascii()
    byte_count = len(value) if ascii_only else len(value.encode("utf-8"))
    if byte_count <= limit:
        return None
    prefix = value[:limit]
    if not ascii_only:
        prefix = prefix.encode("utf-8")[:limit].decode("utf-8", errors="ignore")
    return f"{prefix}[已截断，原文{byte_count}字节]", byte_count


def truncate_event_content(event: _Event) -> _Event:
    """返回处理后的事件副本，无改动或处理失败时返回传入的事件。"""
    event_type = type(event).__name__
    try:
        limit = get_settings().event_storage.content_max_bytes
        event_type = getattr(event, "event", "")
        if not limit or event_type in NEVER_TRUNCATE_EVENT_TYPES:
            return event

        remote = is_remote_forwarded(event)
        content_fields = _CONTENT_FIELDS.get(event_type, ())
        if not remote and not content_fields:
            return event

        result = event

        def replace_field(path: str, value: Any) -> None:
            """首次写入时浅拷贝事件及对应的嵌套对象。"""
            nonlocal result
            if result is event:
                result = copy(event)
            root, _, leaf = path.partition(".")
            if not leaf:
                setattr(result, root, value)
                return
            target = getattr(result, root)
            if target is getattr(event, root):
                target = copy(target)
                setattr(result, root, target)
            if isinstance(target, dict):
                target[leaf] = value
            else:
                setattr(target, leaf, value)

        stripped = []
        if remote:
            for path, empty in (*_REMOTE_SHARED_STRIP, *_REMOTE_STRIP.get(event_type, ())):
                value = _read_field(result, path)
                if value is None or (empty is list and isinstance(value, list) and not value):
                    continue
                replace_field(path, [] if empty is list else None)
                stripped.append(path)

        truncated = {}
        measured: dict[int, tuple[str, int] | None] = {}
        for path, _, main_can_truncate in content_fields:
            if not (remote or main_can_truncate):
                continue
            value = _read_field(result, path)
            if not isinstance(value, str) or len(value) * 4 <= limit:
                continue
            if id(value) not in measured:
                measured[id(value)] = _truncate_text(value, limit)
            if shortened := measured[id(value)]:
                prefix, byte_count = shortened
                replace_field(path, prefix)
                truncated[path] = byte_count

        # 只在真正截断了内容或去掉了大容器字段时记日志，
        # 跳过 model_provider_data 等每个流式片段都有的小字段。
        should_log = bool(truncated) or any(
            path not in ("model_provider_data", "additional_input") for path in stripped
        )
        if result is not event and should_log:
            source = "数字员工" if remote else "主 Agent"
            log_warning(
                f"事件内容已精简 event={event_type} run_id={getattr(event, 'run_id', None)} "
                f"来源={source} 剥离={stripped} 截断字段原文字节数={truncated}"
            )
        return result
    except Exception as exc:
        log_warning(f"事件内容精简失败 event={event_type} {type(exc).__name__}: {exc}")
        return event
