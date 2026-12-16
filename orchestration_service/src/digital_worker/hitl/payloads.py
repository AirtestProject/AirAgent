"""远程 HITL 表单序列化与聚合，不负责触发源或审核详情投影。

字段序列化是目标提取和事件聚合共用的格式规则，留在本模块内实现；
目标提取保留兼容列表及步骤回退语义，事件聚合负责四类待响应请求的去重。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from agno.models.response import ToolExecution
from agno.run.requirement import RunRequirement
from agno.workflow.types import StepRequirement

from digital_worker.hitl.requirements import (
    build_step_requirement_from_event,
    coerce_tool_execution,
    is_run_requirement_unanswered,
    is_step_requirement_pending_confirmation,
    is_step_requirement_pending_output_review,
    is_tool_execution_external_execution_pending,
    is_tool_execution_pending_confirmation,
    is_tool_execution_unanswered,
    iter_executor_requirements,
    iter_run_requirements,
    iter_step_requirements,
)


def _format_tool_args(tool_args: Any) -> str:
    """将工具参数格式化为前端可读摘要。"""
    if not tool_args:
        return ""
    if isinstance(tool_args, dict):
        try:
            import json

            return json.dumps(tool_args, ensure_ascii=False, default=str)
        except Exception:  # noqa: BLE001
            return str(tool_args)
    return str(tool_args)


def _serialize_schema_with_request_id(
    items: list[Any] | None,
    request_id: str | None,
    *,
    allow_free_text: bool = False,
) -> list[dict]:
    """复制并序列化表单字段，附加请求标识及反馈自由输入标志。"""
    serialized: list[dict] = []
    for item in items or []:
        payload = item.to_dict() if hasattr(item, "to_dict") else item
        if isinstance(payload, dict):
            payload = dict(payload)
            if allow_free_text:
                payload["allow_free_text"] = True
            if request_id and not payload.get("id"):
                payload["id"] = request_id
        serialized.append(payload)
    return serialized


def _collect_tool_schemas(
    tool: ToolExecution,
    input_acc: list[dict],
    feedback_acc: list[dict],
) -> None:
    """向两个累积列表追加单个工具的输入和反馈字段。"""
    request_id = tool.tool_call_id or None
    input_acc.extend(
        _serialize_schema_with_request_id(tool.user_input_schema, request_id)
    )
    feedback_acc.extend(
        _serialize_schema_with_request_id(
            tool.user_feedback_schema, request_id, allow_free_text=True
        )
    )


def _build_external_execution_field(tool: ToolExecution) -> dict:
    """将待外部执行的工具转换为执行结果输入字段。"""
    tool_args_summary = _format_tool_args(tool.tool_args)
    return {
        "id": tool.tool_call_id or None,
        "name": "result",
        "field_type": "str",
        "description": f"工具 {tool.tool_name}({tool_args_summary}) 需要外部执行，请提供执行结果",
        "value": None,
    }


def extract_hitl_schemas(
    source: ToolExecution | RunRequirement | StepRequirement | list[Any] | None,
) -> tuple[list[dict] | None, list[dict] | None]:
    """提取续跑目标或兼容列表的输入与反馈字段，不做事件级去重。"""
    if source is None:
        return None, None
    if isinstance(source, RunRequirement):
        return extract_hitl_schemas(source.tool_execution)
    if isinstance(source, StepRequirement):
        if source.requires_executor_input:
            input_acc: list[dict] = []
            feedback_acc: list[dict] = []
            for requirement in iter_executor_requirements(source):
                if not is_run_requirement_unanswered(requirement):
                    continue
                _collect_tool_schemas(
                    requirement.tool_execution, input_acc, feedback_acc
                )
            if input_acc or feedback_acc:
                return input_acc or None, feedback_acc or None
        request_id = source.step_id or None
        user_input_schema = _serialize_schema_with_request_id(
            source.user_input_schema, request_id
        )
        return user_input_schema or None, None
    if isinstance(source, ToolExecution):
        if is_tool_execution_external_execution_pending(source):
            return [_build_external_execution_field(source)], None
        if not is_tool_execution_unanswered(source):
            return None, None
        input_acc = []
        feedback_acc = []
        _collect_tool_schemas(source, input_acc, feedback_acc)
        return input_acc or None, feedback_acc or None

    input_acc = []
    feedback_acc = []
    for item in source:
        if isinstance(item, ToolExecution):
            if is_tool_execution_unanswered(item):
                _collect_tool_schemas(item, input_acc, feedback_acc)
            elif is_tool_execution_external_execution_pending(item):
                input_acc.append(_build_external_execution_field(item))
            continue
        if isinstance(item, RunRequirement):
            if is_run_requirement_unanswered(item):
                _collect_tool_schemas(item.tool_execution, input_acc, feedback_acc)
            continue
        if isinstance(item, StepRequirement):
            sub_input, sub_feedback = extract_hitl_schemas(item)
            if sub_input:
                input_acc.extend(sub_input)
            if sub_feedback:
                feedback_acc.extend(sub_feedback)
            continue
        if isinstance(item, dict) and item.get("answered") is True:
            continue
        request_id = (
            getattr(item, "tool_call_id", None)
            or getattr(item, "step_id", None)
            or (item.get("tool_call_id") if isinstance(item, dict) else None)
        )
        input_acc.extend(
            _serialize_schema_with_request_id(
                getattr(item, "user_input_schema", None)
                or (item.get("user_input_schema") if isinstance(item, dict) else None),
                request_id,
            )
        )
        feedback_acc.extend(
            _serialize_schema_with_request_id(
                getattr(item, "user_feedback_schema", None)
                or (item.get("user_feedback_schema") if isinstance(item, dict) else None),
                request_id,
                allow_free_text=True,
            )
        )
    return input_acc or None, feedback_acc or None


@dataclass
class AggregatedHITLPayload:
    """待响应表单、确认和输出审核请求，空类别保持为空值。"""

    user_input_schema: list[dict] | None = None
    user_feedback_schema: list[dict] | None = None
    confirmation_requests: list[dict] | None = None
    output_review_requests: list[dict] | None = None


def extract_all_unanswered_hitl_payload(source: Any) -> AggregatedHITLPayload:
    """按工具或步骤请求标识去重，聚合暂停事件中的全部待响应请求。"""
    if source is None:
        return AggregatedHITLPayload()

    input_acc: list[dict] = []
    feedback_acc: list[dict] = []
    confirmation_acc: list[dict] = []
    output_review_acc: list[dict] = []
    seen_tool_call_ids: set[str] = set()
    seen_step_request_ids: set[str] = set()
    seen_confirmation_ids: set[str] = set()
    seen_output_review_ids: set[str] = set()

    def _add_tool(tool: ToolExecution | None) -> None:
        if tool is None:
            return
        dedup_key = tool.tool_call_id or f"_obj:{id(tool)}"
        if dedup_key in seen_tool_call_ids:
            return
        if is_tool_execution_unanswered(tool):
            seen_tool_call_ids.add(dedup_key)
            _collect_tool_schemas(tool, input_acc, feedback_acc)
            return
        if is_tool_execution_pending_confirmation(tool):
            seen_tool_call_ids.add(dedup_key)
            tool_args_summary = _format_tool_args(tool.tool_args)
            func_desc = (
                f"{tool.tool_name or '未知工具'}({tool_args_summary})"
                if tool_args_summary
                else (tool.tool_name or "未知工具")
            )
            if tool.confirmation_note:
                message = f"请确认执行 {func_desc}：{tool.confirmation_note}"
            else:
                message = f"请确认执行 {func_desc}？"
            confirmation_acc.append(
                {
                    "id": tool.tool_call_id or None,
                    "message": message,
                    "note": tool.confirmation_note or None,
                    "tool_name": tool.tool_name or None,
                    "tool_args": tool.tool_args or {},
                }
            )
            return
        if is_tool_execution_external_execution_pending(tool):
            seen_tool_call_ids.add(dedup_key)
            input_acc.append(_build_external_execution_field(tool))

    def _add_step_requirement(step_req: StepRequirement) -> None:
        if step_req.requires_executor_input:
            for run_requirement in iter_executor_requirements(step_req):
                _add_tool(run_requirement.tool_execution)
            return
        request_id = step_req.step_id or None
        if step_req.requires_user_input or step_req.requires_route_selection:
            dedup_key = request_id or f"_step_obj:{id(step_req)}"
            if dedup_key not in seen_step_request_ids:
                seen_step_request_ids.add(dedup_key)
                input_acc.extend(
                    _serialize_schema_with_request_id(
                        step_req.user_input_schema, request_id
                    )
                )
        if is_step_requirement_pending_confirmation(step_req):
            confirm_dedup = request_id or f"_step_confirm:{id(step_req)}"
            if confirm_dedup not in seen_confirmation_ids:
                seen_confirmation_ids.add(confirm_dedup)
                confirmation_acc.append(
                    {
                        "id": request_id,
                        "message": step_req.confirmation_message or None,
                        "note": None,
                    }
                )
        if is_step_requirement_pending_output_review(step_req):
            review_dedup = request_id or f"_step_review:{id(step_req)}"
            if review_dedup not in seen_output_review_ids:
                seen_output_review_ids.add(review_dedup)
                output_review_acc.append(
                    {
                        "id": request_id,
                        "message": step_req.output_review_message or None,
                        "step_output": _serialize_step_output(step_req.step_output),
                        "is_post_execution": bool(step_req.is_post_execution),
                    }
                )

    for tool in getattr(source, "tools", None) or []:
        _add_tool(coerce_tool_execution(tool))
    for run_requirement in iter_run_requirements(source):
        _add_tool(run_requirement.tool_execution)
    rebuilt_step_requirement = build_step_requirement_from_event(source)
    if rebuilt_step_requirement is not None:
        _add_step_requirement(rebuilt_step_requirement)
    for step_requirement in iter_step_requirements(source):
        _add_step_requirement(step_requirement)
    return AggregatedHITLPayload(
        user_input_schema=input_acc or None,
        user_feedback_schema=feedback_acc or None,
        confirmation_requests=confirmation_acc or None,
        output_review_requests=output_review_acc or None,
    )


def _serialize_step_output(step_output: Any) -> Any:
    """把步骤输出转为可序列化结构，兼容框架与 Pydantic 对象。"""
    if step_output is None:
        return None
    to_dict = getattr(step_output, "to_dict", None)
    if callable(to_dict):
        try:
            return to_dict()
        except Exception:  # noqa: BLE001
            pass
    model_dump = getattr(step_output, "model_dump", None)
    if callable(model_dump):
        try:
            return model_dump(mode="json")
        except Exception:  # noqa: BLE001
            pass
    if isinstance(step_output, (dict, list, str, int, float, bool)):
        return step_output
    return str(step_output)
