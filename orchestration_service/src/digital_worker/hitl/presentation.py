"""远程 HITL 事件的触发源与前端审核详情投影，不聚合或筛选表单。"""

from __future__ import annotations

from typing import Any

from digital_worker.hitl.requirements import (
    coerce_tool_execution,
    iter_executor_requirements,
    iter_run_requirements,
    iter_step_requirements,
)
from schema.task import TaskHITLInfo


def extract_hitl_trigger_info(source: Any) -> tuple[list[dict] | None, list[dict] | None]:
    """投影事件携带的工具和步骤详情，保留来源顺序与重复项，空类别返回空值。"""
    if source is None:
        return None, None
    tools = [
        coerce_tool_execution(raw_tool)
        for raw_tool in getattr(source, "tools", None) or []
    ]
    tools.extend(
        requirement.tool_execution for requirement in iter_run_requirements(source)
    )
    step_requirements = iter_step_requirements(source)
    for step_requirement in step_requirements:
        tools.extend(
            requirement.tool_execution
            for requirement in iter_executor_requirements(step_requirement)
        )
    tools_info = [
        {
            "tool_call_id": tool.tool_call_id or "",
            "tool_name": tool.tool_name or "",
            "tool_args": tool.tool_args or {},
        }
        for tool in tools
        if tool is not None
    ]
    steps_info = [
        {
            "step_id": requirement.step_id or "",
            "step_name": requirement.step_name or None,
        }
        for requirement in step_requirements
    ]
    if not steps_info:
        step_id = getattr(source, "step_id", None)
        step_name = getattr(source, "step_name", None)
        if step_id or step_name:
            steps_info = [{
                "step_id": step_id or "",
                "step_name": step_name or None,
            }]
    return tools_info or None, steps_info or None


def build_remote_hitl_review(event: Any) -> TaskHITLInfo:
    """将请求事件投影为人工介入详情，保留表单空值与外部执行标记。"""
    return TaskHITLInfo(
        hitl_id=getattr(event, "hitl_id", "") or None,
        user_input_schema=getattr(event, "user_input_schema", None),
        user_feedback_schema=getattr(event, "user_feedback_schema", None),
        confirmation_requests=getattr(event, "confirmation_requests", None),
        output_review_requests=getattr(event, "output_review_requests", None),
        external_execution=bool(getattr(event, "external_execution", False)),
    )
