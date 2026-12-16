"""远程 HITL 框架对象还原、待响应判定与续跑目标选择。"""

from __future__ import annotations

from typing import Any

from agno.models.response import ToolExecution
from agno.run.requirement import RunRequirement
from agno.utils.log import log_warning
from agno.workflow.types import StepRequirement, UserInputField

from digital_worker.ids import extract_real_run_id
from digital_worker.types import DigitalWorkerPauseSignal


def build_executor_step_requirement(
    target: ToolExecution | RunRequirement | StepRequirement,
    paused_signal: DigitalWorkerPauseSignal,
    *,
    step_id: str,
    workflow_run_id: str | None = None,
) -> StepRequirement:
    """为执行器级暂停构造步骤请求，区分外层工作流与内部执行器运行标识。"""
    if isinstance(target, StepRequirement):
        return target
    requirement = target if isinstance(target, RunRequirement) else RunRequirement(target)
    pause_event = paused_signal.pause_event
    explicit_run_id = getattr(pause_event, "executor_run_id", None)
    executor_run_id = (
        paused_signal.executor_run_id
        or (explicit_run_id if isinstance(explicit_run_id, str) and explicit_run_id else None)
        or extract_real_run_id(
            getattr(pause_event, "run_id", None),
            step_id,
            workflow_run_id,
        )
    )
    return StepRequirement(
        step_id=getattr(pause_event, "step_id", None) or "",
        step_name=getattr(pause_event, "step_name", None),
        step_index=getattr(pause_event, "step_index", None),
        step_type="Step",
        requires_executor_input=True,
        executor_requirements=[requirement.to_dict()],
        executor_id=getattr(pause_event, "executor_id", None),
        executor_name=getattr(pause_event, "executor_name", None),
        executor_run_id=executor_run_id,
        executor_type=getattr(pause_event, "executor_type", None),
        executor_session_id=getattr(pause_event, "executor_session_id", None),
    )


def coerce_tool_execution(source: Any) -> ToolExecution | None:
    """还原边界输入中的工具对象；无法还原时记录警告并返回空。"""
    if isinstance(source, ToolExecution):
        return source
    if isinstance(source, dict):
        try:
            return ToolExecution.from_dict(source)
        except Exception as exc:  # noqa: BLE001
            log_warning("无法反序列化远程 ToolExecution: %s", exc)
    return None


def coerce_run_requirement(source: Any) -> RunRequirement | None:
    """还原边界输入中的运行请求；无法还原时记录警告并返回空。"""
    if isinstance(source, RunRequirement):
        return source
    if isinstance(source, dict):
        try:
            return RunRequirement.from_dict(source)
        except Exception as exc:  # noqa: BLE001
            log_warning("无法反序列化远程 RunRequirement: %s", exc)
    return None


def coerce_step_requirement(source: Any) -> StepRequirement | None:
    """还原边界输入中的步骤请求；无法还原时记录警告并返回空。"""
    if isinstance(source, StepRequirement):
        return source
    if isinstance(source, dict):
        try:
            return StepRequirement.from_dict(source)
        except Exception as exc:  # noqa: BLE001
            log_warning("无法反序列化远程 StepRequirement: %s", exc)
    return None


def is_tool_execution_unanswered(tool: ToolExecution | None) -> bool:
    """判断工具是否仍暂停等待用户输入，不包含确认和外部执行。"""
    if tool is None:
        return False
    if tool.answered is True:
        return False
    if not tool.requires_user_input:
        return False
    return bool(tool.is_paused)


def is_tool_execution_external_execution_pending(tool: ToolExecution | None) -> bool:
    """判断工具是否等待外部执行结果。"""
    if tool is None:
        return False
    return bool(tool.external_execution_required) and tool.result is None


def is_tool_execution_pending_confirmation(tool: ToolExecution | None) -> bool:
    """判断工具是否尚未提交确认结果。"""
    if tool is None:
        return False
    if not tool.requires_confirmation:
        return False
    return tool.confirmed is None


def is_step_requirement_pending_confirmation(step_req: StepRequirement) -> bool:
    """判断步骤是否仍等待执行前确认。"""
    if not step_req.requires_confirmation:
        return False
    return step_req.confirmed is None


def is_step_requirement_pending_output_review(step_req: StepRequirement) -> bool:
    """判断步骤是否仍等待执行后的输出审核。"""
    if not bool(step_req.requires_output_review):
        return False
    return step_req.confirmed is None


def is_run_requirement_unanswered(requirement: RunRequirement | None) -> bool:
    """判断运行请求是否仍需要输入、确认或外部执行。"""
    if requirement is None:
        return False
    tool = requirement.tool_execution
    if tool is None:
        return False
    if is_tool_execution_unanswered(tool):
        return True
    if is_tool_execution_pending_confirmation(tool):
        return True
    return is_tool_execution_external_execution_pending(tool)


def extract_primary_paused_tool(source: Any) -> ToolExecution | None:
    """按输入、确认、外部执行顺序提取最新未应答工具，并兼容嵌套请求。"""
    tools = getattr(source, "tools", None)
    parsed_tools = [coerce_tool_execution(tool) for tool in reversed(list(tools or []))]
    for parsed_tool in parsed_tools:
        if is_tool_execution_unanswered(parsed_tool):
            return parsed_tool
    for parsed_tool in parsed_tools:
        if is_tool_execution_pending_confirmation(parsed_tool):
            return parsed_tool
    for parsed_tool in parsed_tools:
        if is_tool_execution_external_execution_pending(parsed_tool):
            return parsed_tool
    for requirement in reversed(iter_run_requirements(source)):
        if is_run_requirement_unanswered(requirement):
            return requirement.tool_execution
    for step_requirement in reversed(iter_step_requirements(source)):
        for requirement in reversed(iter_executor_requirements(step_requirement)):
            if is_run_requirement_unanswered(requirement):
                return requirement.tool_execution
    return None


def iter_run_requirements(source: Any) -> list[RunRequirement]:
    """收集并还原暂停事件上的运行请求。"""
    requirements = getattr(source, "requirements", None) or []
    parsed: list[RunRequirement] = []
    for requirement in requirements:
        parsed_requirement = coerce_run_requirement(requirement)
        if parsed_requirement is not None:
            parsed.append(parsed_requirement)
    return parsed


def iter_step_requirements(source: Any) -> list[StepRequirement]:
    """收集真正的步骤请求，不把执行器运行请求误还原为步骤请求。"""
    requirements = getattr(source, "step_requirements", None) or []
    if not requirements:
        requirements = getattr(source, "step_requirement", None) or []
    if isinstance(requirements, (dict, StepRequirement)):
        requirements = [requirements]
    parsed: list[StepRequirement] = []
    for requirement in requirements:
        parsed_requirement = coerce_step_requirement(requirement)
        if parsed_requirement is not None:
            parsed.append(parsed_requirement)
    return parsed


def build_step_requirement_from_event(source: Any) -> StepRequirement | None:
    """从工作流暂停事件重建续跑请求；无法识别的事件返回空。"""
    event_name = getattr(source, "event", "")
    step_id = getattr(source, "step_id", None)
    executor_requirements = getattr(source, "executor_requirements", None) or []
    if executor_requirements:
        run_requirements = [
            requirement.to_dict()
            for requirement in (coerce_run_requirement(item) for item in executor_requirements)
            if requirement is not None
        ]
        if run_requirements:
            return StepRequirement(
                step_id=step_id or "",
                step_name=getattr(source, "step_name", None),
                step_index=getattr(source, "step_index", None),
                step_type="Step",
                requires_executor_input=True,
                executor_requirements=run_requirements,
                executor_id=getattr(source, "executor_id", None),
                executor_name=getattr(source, "executor_name", None),
                executor_run_id=getattr(source, "executor_run_id", None),
                executor_type=getattr(source, "executor_type", None),
                executor_session_id=getattr(source, "executor_session_id", None),
            )
    if event_name == "StepPaused" or getattr(source, "requires_user_input", False):
        return StepRequirement(
            step_id=step_id or "",
            step_name=getattr(source, "step_name", None),
            step_index=getattr(source, "step_index", None),
            step_type="Step",
            requires_confirmation=getattr(source, "requires_confirmation", False),
            confirmation_message=getattr(source, "confirmation_message", None),
            requires_user_input=getattr(source, "requires_user_input", False),
            user_input_message=getattr(source, "user_input_message", None),
            user_input_schema=_coerce_user_input_schema(
                getattr(source, "user_input_schema", None)
            ),
        )
    if event_name == "RouterPaused":
        return StepRequirement(
            step_id=step_id or "",
            step_name=getattr(source, "step_name", None),
            step_index=getattr(source, "step_index", None),
            step_type="Router",
            requires_route_selection=True,
            available_choices=getattr(source, "available_choices", None),
            allow_multiple_selections=getattr(
                source, "allow_multiple_selections", False
            ),
            user_input_message=getattr(source, "user_input_message", None),
        )
    if event_name == "StepOutputReview" or getattr(source, "requires_output_review", False):
        return StepRequirement(
            step_id=step_id or "",
            step_name=getattr(source, "step_name", None),
            step_index=getattr(source, "step_index", None),
            step_type="Step",
            requires_output_review=True,
            output_review_message=getattr(source, "output_review_message", None),
            is_post_execution=True,
        )
    return None


def _coerce_user_input_schema(source: Any) -> list[UserInputField] | None:
    """还原步骤输入字段，跳过无法反序列化的字段。"""
    if not source:
        return None
    fields: list[UserInputField] = []
    for item in source:
        if isinstance(item, UserInputField):
            fields.append(item)
        elif isinstance(item, dict):
            try:
                fields.append(UserInputField.from_dict(item))
            except Exception as exc:  # noqa: BLE001
                log_warning("无法反序列化远程 UserInputField: %s", exc)
    return fields or None


def iter_executor_requirements(step_requirement: StepRequirement) -> list[RunRequirement]:
    """还原步骤中嵌套的执行器运行请求。"""
    parsed: list[RunRequirement] = []
    for requirement in step_requirement.executor_requirements or []:
        parsed_requirement = coerce_run_requirement(requirement)
        if parsed_requirement is not None:
            parsed.append(parsed_requirement)
    return parsed


def is_requires_user_input_hitl(source: Any) -> bool:
    """判断各级暂停请求是否包含尚未应答的用户输入。"""
    if source is None:
        return False
    for tool in getattr(source, "tools", None) or []:
        parsed = coerce_tool_execution(tool)
        if parsed is None:
            continue
        if parsed.answered is True:
            continue
        if parsed.requires_user_input:
            return True
    for requirement in iter_run_requirements(source):
        tool = requirement.tool_execution
        if tool is None:
            continue
        if tool.answered is True:
            continue
        if tool.requires_user_input:
            return True
    for step_req in iter_step_requirements(source):
        if step_req.requires_user_input:
            return True
        for run_req in iter_executor_requirements(step_req):
            tool = run_req.tool_execution
            if tool is None:
                continue
            if tool.answered is True:
                continue
            if tool.requires_user_input:
                return True
    return False


def is_external_execution_required(
    hitl_target: ToolExecution | RunRequirement | StepRequirement,
) -> bool:
    """判断选定的工具、运行或步骤请求是否要求外部执行。"""
    if isinstance(hitl_target, ToolExecution):
        return bool(getattr(hitl_target, "external_execution_required", False))
    if isinstance(hitl_target, RunRequirement):
        tool = getattr(hitl_target, "tool_execution", None)
        return bool(getattr(tool, "external_execution_required", False)) if tool else False
    if isinstance(hitl_target, StepRequirement):
        for req_dict in getattr(hitl_target, "executor_requirements", None) or []:
            requirement = coerce_run_requirement(req_dict)
            if requirement is not None:
                tool = getattr(requirement, "tool_execution", None)
                if tool and getattr(tool, "external_execution_required", False):
                    return True
        return False
    return False


def extract_hitl_target(source: Any) -> ToolExecution | RunRequirement | StepRequirement | None:
    """提取需要回填的最小框架对象，优先选择最新未应答的步骤或运行请求。"""
    rebuilt_step_requirement = build_step_requirement_from_event(source)
    if rebuilt_step_requirement is not None:
        step_requirements = [rebuilt_step_requirement]
    else:
        step_requirements = iter_step_requirements(source)
    for step_requirement in reversed(step_requirements):
        if step_requirement.requires_executor_input:
            for requirement in reversed(iter_executor_requirements(step_requirement)):
                if is_run_requirement_unanswered(requirement):
                    return step_requirement
        if (
            step_requirement.requires_user_input
            or step_requirement.requires_route_selection
            or step_requirement.requires_confirmation
            or step_requirement.requires_output_review
        ):
            return step_requirement
    for requirement in reversed(iter_run_requirements(source)):
        if is_run_requirement_unanswered(requirement):
            return requirement
    return extract_primary_paused_tool(source)
