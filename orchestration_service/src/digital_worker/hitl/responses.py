"""用户 HITL 响应到工具、运行及步骤请求的回填。"""

from __future__ import annotations

from typing import Any

from agno.models.response import ToolExecution
from agno.run.requirement import RunRequirement
from agno.workflow.types import StepRequirement

from digital_worker.hitl.requirements import (
    is_run_requirement_unanswered,
    is_step_requirement_pending_confirmation,
    is_step_requirement_pending_output_review,
    is_tool_execution_external_execution_pending,
    iter_executor_requirements,
)


def _confirmation_lookup(user_payload: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """将确认响应按请求标识索引，缺失标识保留为空字符串键。"""
    confirmations = user_payload.get("confirmations") or []
    lookup: dict[str, dict[str, Any]] = {}
    for entry in confirmations:
        if not isinstance(entry, dict):
            continue
        key = str(entry.get("id") or "")
        lookup[key] = entry
    return lookup


def _output_review_lookup(user_payload: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """将输出审核响应按请求标识索引。"""
    reviews = user_payload.get("output_reviews") or []
    lookup: dict[str, dict[str, Any]] = {}
    for entry in reviews:
        if not isinstance(entry, dict):
            continue
        key = str(entry.get("id") or "")
        lookup[key] = entry
    return lookup


def _resolve_payload_entry(
    lookup: dict[str, dict[str, Any]],
    request_id: str | None,
) -> dict[str, Any] | None:
    """按标识匹配响应，仅在唯一无标识响应时使用兼容回退。"""
    if not lookup:
        return None
    if request_id and request_id in lookup:
        return lookup[request_id]
    if "" in lookup and len(lookup) == 1:
        return lookup[""]
    return None


def apply_user_payload_to_tool(
    tool: ToolExecution,
    user_payload: dict[str, Any],
) -> None:
    """就地回填输入、反馈、确认或外部执行结果，保留框架消费标志。"""
    if is_tool_execution_external_execution_pending(tool):
        user_inputs = user_payload.get("user_inputs") or []
        for entry in user_inputs:
            if isinstance(entry, dict) and entry.get("name") == "result":
                tool.result = entry.get("value")
                return
        return
    user_inputs = user_payload.get("user_inputs") or []
    user_selections = user_payload.get("user_selections") or []
    if user_inputs and tool.user_input_schema:
        values_by_name: dict[str, Any] = {}
        for entry in user_inputs:
            if isinstance(entry, dict) and "name" in entry:
                values_by_name[str(entry["name"])] = entry.get("value")
        for field in tool.user_input_schema:
            if field.name in values_by_name:
                field.value = values_by_name[field.name]
        if all(field.value is not None for field in tool.user_input_schema):
            tool.answered = True
    if user_selections and tool.user_feedback_schema:
        selections_by_question: dict[str, list[str]] = {}
        for entry in user_selections:
            if isinstance(entry, dict) and "question" in entry:
                selected = entry.get("selected_options") or []
                if isinstance(selected, list):
                    selections_by_question[str(entry["question"])] = [
                        str(item) for item in selected
                    ]
        for question in tool.user_feedback_schema:
            if question.question in selections_by_question:
                question.selected_options = selections_by_question[question.question]
                if question.options:
                    for option in question.options:
                        option.selected = option.label in question.selected_options
        if all(question.selected_options is not None for question in tool.user_feedback_schema):
            tool.answered = True
    if tool.requires_confirmation and tool.confirmed is None:
        confirmation_lookup = _confirmation_lookup(user_payload)
        entry = _resolve_payload_entry(confirmation_lookup, tool.tool_call_id)
        if entry is not None:
            confirmed_value = entry.get("confirmed")
            if isinstance(confirmed_value, bool):
                tool.confirmed = confirmed_value
            note = entry.get("note")
            if isinstance(note, str) and note:
                tool.confirmation_note = note


def apply_user_payload_to_requirement(
    requirement: RunRequirement,
    user_payload: dict[str, Any],
) -> None:
    """回填运行请求，并同步其输入及反馈字段。"""
    if requirement.tool_execution is None:
        return
    apply_user_payload_to_tool(requirement.tool_execution, user_payload)
    requirement.user_input_schema = requirement.tool_execution.user_input_schema
    requirement.user_feedback_schema = requirement.tool_execution.user_feedback_schema


def apply_user_payload_to_step_requirement(
    requirement: StepRequirement,
    user_payload: dict[str, Any],
) -> None:
    """回填步骤请求；执行器请求只更新最新未应答项。"""
    if requirement.requires_executor_input:
        resolved_requirements = iter_executor_requirements(requirement)
        target_index = next(
            (
                index
                for index in range(len(resolved_requirements) - 1, -1, -1)
                if is_run_requirement_unanswered(resolved_requirements[index])
            ),
            None,
        )
        if target_index is not None:
            apply_user_payload_to_requirement(
                resolved_requirements[target_index], user_payload
            )
        requirement.executor_requirements = [
            run_requirement.to_dict() for run_requirement in resolved_requirements
        ]
        return
    user_inputs = user_payload.get("user_inputs") or []
    values_by_name: dict[str, Any] = {}
    for entry in user_inputs:
        if isinstance(entry, dict) and "name" in entry:
            values_by_name[str(entry["name"])] = entry.get("value")
    if values_by_name:
        requirement.set_user_input(validate=False, **values_by_name)
    if is_step_requirement_pending_confirmation(requirement):
        entry = _resolve_payload_entry(
            _confirmation_lookup(user_payload), requirement.step_id
        )
        if entry is not None:
            confirmed_value = entry.get("confirmed")
            if isinstance(confirmed_value, bool):
                if confirmed_value:
                    requirement.confirm()
                else:
                    requirement.reject(feedback=entry.get("note"))
    if is_step_requirement_pending_output_review(requirement):
        entry = _resolve_payload_entry(
            _output_review_lookup(user_payload), requirement.step_id
        )
        if entry is not None:
            approved_value = entry.get("approved")
            if isinstance(approved_value, bool):
                if approved_value:
                    edited_output = entry.get("edited_output")
                    if edited_output is not None:
                        requirement.edit(edited_output)
                    else:
                        requirement.confirm()
                else:
                    requirement.reject(feedback=entry.get("feedback"))


def apply_user_payload_to_hitl_target(
    target: ToolExecution | RunRequirement | StepRequirement,
    user_payload: dict[str, Any],
) -> None:
    """按照已选择的框架对象类型回填响应。"""
    if isinstance(target, ToolExecution):
        apply_user_payload_to_tool(target, user_payload)
    elif isinstance(target, RunRequirement):
        apply_user_payload_to_requirement(target, user_payload)
    elif isinstance(target, StepRequirement):
        apply_user_payload_to_step_requirement(target, user_payload)
