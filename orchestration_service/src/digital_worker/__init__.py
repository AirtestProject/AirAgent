"""数字员工公共接口。

包根只解析生产调用方实际以 ``from digital_worker import ...`` 使用的契约（对象入口、
直连标识、上下文与后置适配）；其余符号一律从实现子模块直接导入，不做平行再导出。
新增导出前先确认调用方确实走包根，否则直接放入实现模块。
"""

from importlib import import_module
from typing import Any


_EXPORTS = {
    "DigitalWorker": ("digital_worker.worker", "DigitalWorker"),
    "DigitalWorkerTerminalState": ("digital_worker.types", "DigitalWorkerTerminalState"),
    "UPSTREAM_CONTEXT_SESSION_KEY": (
        "digital_worker.context_injection",
        "UPSTREAM_CONTEXT_SESSION_KEY",
    ),
    "build_context_injection": (
        "digital_worker.context_injection",
        "build_context_injection",
    ),
    "build_upstream_context": (
        "digital_worker.context_injection",
        "build_upstream_context",
    ),
    "resolve_consumer_input_schema": (
        "digital_worker.context_injection",
        "resolve_consumer_input_schema",
    ),
    "DIRECT_PLAN_ID": ("digital_worker.direct", "DIRECT_PLAN_ID"),
    "DIRECT_PLAN_STEP_ID": ("digital_worker.direct", "DIRECT_PLAN_STEP_ID"),
    "LOOP_DIRECT_AGENT_INFO_KEY": (
        "digital_worker.direct",
        "LOOP_DIRECT_AGENT_INFO_KEY",
    ),
    "LOOP_DIRECT_INSTRUCTION_KEY": (
        "digital_worker.direct",
        "LOOP_DIRECT_INSTRUCTION_KEY",
    ),
    "LOOP_DIRECT_PLAN_DISPLAY_KEY": (
        "digital_worker.direct",
        "LOOP_DIRECT_PLAN_DISPLAY_KEY",
    ),
    "build_remote_hitl_review": (
        "digital_worker.hitl.presentation",
        "build_remote_hitl_review",
    ),
    "extract_all_unanswered_hitl_payload": (
        "digital_worker.hitl.payloads",
        "extract_all_unanswered_hitl_payload",
    ),
    "extract_hitl_schemas": ("digital_worker.hitl.payloads", "extract_hitl_schemas"),
    "set_direct_route_state": ("digital_worker.direct", "set_direct_route_state"),
    "extract_parent_session_id": ("digital_worker.ids", "extract_parent_session_id"),
    "describe_error": ("digital_worker.error_messages", "describe_error"),
    "FOLLOWUP_STEP_ID_PREFIX": ("digital_worker.followup", "FOLLOWUP_STEP_ID_PREFIX"),
    "SYNTHETIC_FIELD": ("digital_worker.followup", "SYNTHETIC_FIELD"),
    "SYNTHETIC_FOLLOW_UP": ("digital_worker.followup", "SYNTHETIC_FOLLOW_UP"),
    "build_followup_instruction": (
        "digital_worker.followup",
        "build_followup_instruction",
    ),
    "expand_plan_follow_ups": ("digital_worker.followup", "expand_plan_follow_ups"),
    "followup_step_id": ("digital_worker.followup", "followup_step_id"),
    "is_followup_step": ("digital_worker.followup", "is_followup_step"),
    "resolve_follow_up_worker": ("digital_worker.followup", "resolve_follow_up_worker"),
}

__all__ = list(_EXPORTS)


def __getattr__(name: str) -> Any:
    """按显式映射解析公共对象，并在本包缓存其原对象身份。"""
    target = _EXPORTS.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module_name, attribute = target
    value = getattr(import_module(module_name), attribute)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    """列出公共导出，便于交互发现，不触发实现模块加载。"""
    return sorted(set(globals()) | set(__all__))
