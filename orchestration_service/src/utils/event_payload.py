"""事件字典转换的受限标量快路径。"""

from dataclasses import fields
from typing import Any, Callable, NamedTuple

from agno.run.agent import IntermediateRunContentEvent
from agno.run.agent import RunContentEvent as AgentRunContentEvent
from agno.run.team import RunContentEvent as TeamRunContentEvent
from agno.run.workflow import (
    WorkflowAgentCompletedEvent,
    WorkflowAgentStartedEvent,
    WorkflowStartedEvent,
)


class _ScalarPlan(NamedTuple):
    names: tuple[str, ...]
    allowed: frozenset[str]
    serializer: Callable[..., dict]


_SCALAR_TYPES = frozenset((str, int, float, bool))
_SPECIAL_FIELDS = frozenset({
    "tools", "tool", "metadata", "image", "images", "videos", "audio",
    "response_audio", "citations", "member_responses", "reasoning_messages",
    "reasoning_steps", "references", "additional_input", "session_summary",
    "metrics", "run_input", "requirements", "tasks", "memories", "followups",
    "files", "run_output", "step_results", "step_executor_runs",
    "step_requirements", "step_response", "iteration_results", "all_results",
})

# 只缓存固定类型的字段规则，不缓存事件数据。未知类型和子类保留各自的转换规则。
_PLANS = {}
for _event_type in (
    AgentRunContentEvent,
    TeamRunContentEvent,
    IntermediateRunContentEvent,
    WorkflowStartedEvent,
    WorkflowAgentStartedEvent,
    WorkflowAgentCompletedEvent,
):
    _names = tuple(field.name for field in fields(_event_type))
    _PLANS[_event_type] = _ScalarPlan(
        _names, frozenset(_names), _event_type.to_dict
    )


def _scalar_payload(event: Any, plan: _ScalarPlan) -> dict | None:
    """转换白名单内的纯标量事件；不满足约束时返回 None。"""
    state = event.__dict__
    if (
        type(event).to_dict is not plan.serializer
        or not state.keys() <= plan.allowed
    ):
        return None
    payload = {}
    for name in plan.names:
        value = getattr(event, name)
        if value is None:
            continue
        # 不用 isinstance：枚举及内置类型的子类可能有不同的复制或转换语义。
        if name in _SPECIAL_FIELDS or type(value) not in _SCALAR_TYPES:
            return None
        payload[name] = value
    return payload


def event_to_dict(event: Any) -> dict:
    """将事件转换为独立字典，复杂事件仍调用原有转换方法。

    Args:
        event: 待转换的事件，可提供实例级或子类自定义的 to_dict。

    Returns:
        保留原字段顺序及顶层 None 过滤规则的事件字典。
    """
    plan = _PLANS.get(type(event))
    if plan is not None:
        payload = _scalar_payload(event, plan)
        if payload is not None:
            return payload
    return event.to_dict()


__all__ = ["event_to_dict"]
