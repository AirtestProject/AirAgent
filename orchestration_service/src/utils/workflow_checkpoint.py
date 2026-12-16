# coding=utf-8
"""Workflow tool-batch checkpoint 的语义模型与运行时上下文。"""

from __future__ import annotations

import copy
from contextvars import ContextVar
from dataclasses import dataclass, field
from time import time
from typing import Any, AsyncIterator, Literal, TypeVar

from pydantic import BaseModel, ConfigDict, Field

from agno.metrics import RunMetrics
from agno.run.agent import RunOutput
from agno.run.base import RunStatus
from agno.utils.message import safe_truncation_index

from billing.service import clear_usage
from extensions.contracts import RunIdentity
from extensions.projections import (
    RunDocument, SessionDocument, StateProjection, project_data_sync, project_history,
)


CHECKPOINT_SCHEMA_VERSION = 1
LOOP_EXECUTE_STEP = "loop_execute"

# 计划步骤状态白名单：必须与 ``tools.task_tools`` 中 PlanStep 允许的状态保持同源
# （含 ``cancelled``——用户取消会把步骤就地标成该终态，见 task_tools 的计划更新）。
# 曾经漏掉 ``cancelled``，导致"取消过步骤的会话"每次 checkpoint 投影都校验失败、
# 语义状态被整份丢弃，HITL/续跑恢复拿不到计划与步骤结果。
TaskPlanStepStatus = Literal[
    "pending", "retry", "succeeded", "failed", "skipped", "timeout", "cancelled"
]


class TaskPlanStepCheckpointV1(BaseModel):
    """Checkpoint 中允许持久化的计划步骤。"""

    model_config = ConfigDict(extra="forbid")

    step_id: str
    description: str
    agent_id: str = ""
    candidate_agent_ids: list[str] = Field(default_factory=list)
    status: TaskPlanStepStatus
    depends_on: list[str] = Field(default_factory=list)
    # follow-up 合成步骤（digital_worker.followup）随计划持久化的系统键：
    # synthetic 标记与执行期物化的 instruction。不纳入 allowlist 会让
    # extra="forbid" 把含合成步骤的整轮语义 checkpoint 抛错丢弃（普通步骤与
    # step_results 一起丢），恢复链路静默失效；普通步骤取默认空串，无行为影响
    # （is_followup_step 对空标记不命中，instruction 执行期每次重新物化）。
    synthetic: str = ""
    instruction: str = ""


class TaskStepResultCheckpointV1(BaseModel):
    """Checkpoint 中允许持久化的完整步骤结果。"""

    model_config = ConfigDict(extra="forbid")

    step_id: str
    agent_id: str
    status: str
    result_ref: str
    result_summary: str
    result_text: str


class TaskToolkitCheckpointStateV1(BaseModel):
    """TaskToolkit 恢复后仍会读写的最小状态。"""

    model_config = ConfigDict(extra="forbid")

    trace_id: str
    # 会话级稳定请求标识，供 _reset_plan_if_new_request 判断"新请求"；恢复时由
    # overlay_checkpoint_state 从 shared_state 传播，跨恢复保留计划不被误重置。
    request_trace_id: str = ""
    plan_id: str
    plan_goal: str = ""
    plan_steps: list[TaskPlanStepCheckpointV1] = Field(default_factory=list)
    step_results: dict[str, TaskStepResultCheckpointV1] = Field(default_factory=dict)


class CheckpointSemanticStateV1(BaseModel):
    """版本 1 checkpoint payload。"""

    model_config = ConfigDict(extra="forbid", frozen=True)

    task_toolkit_state: TaskToolkitCheckpointStateV1


def capture_semantic_state(
    session_state: dict[str, Any] | None,
) -> CheckpointSemanticStateV1 | None:
    """按 allowlist 投影并冻结当前 TaskToolkit 状态。

    语义状态是**可选**的：本轮还没有计划、或会话态里没有 ``task_toolkit_state``
    时返回 None，由调用方跳过语义快照（checkpoint 仍照常保存工具消息）。返回 None
    而不是抛错，是因为"没有状态可存"是正常形态；只有状态形状非法（多余字段、
    非白名单取值）才抛 ``ValidationError``，由调用方告警并保留原生 checkpoint。

    Args:
        session_state: 本轮会话态。

    Returns:
        CheckpointSemanticStateV1 | None: 冻结后的语义状态；无可存状态时 None。
    """
    raw = (session_state or {}).get("task_toolkit_state")
    if not isinstance(raw, dict) or not raw:
        # 空 dict 与缺键等价：没有计划/步骤结果可存，直接跳过语义快照。
        return None
    # Pydantic 的 JSON round-trip 同时完成规范化和有界深复制；不会遍历其他状态。
    projected = CheckpointSemanticStateV1.model_validate(
        {"task_toolkit_state": raw}
    )
    return CheckpointSemanticStateV1.model_validate_json(projected.model_dump_json())


@dataclass(frozen=True, slots=True)
class CheckpointCaptureScope:
    """一次固定主 Agent 执行的 checkpoint 捕获坐标。"""

    workflow_id: str
    workflow_session_id: str
    workflow_run_id: str
    agent_session_id: str
    agent_run_id: str
    step_name: str
    main_agent: Any
    repository: Any
    finalize_resolved_batch: bool = False
    pending_events: list[Any] = field(default_factory=list, compare=False, repr=False)
    emitted_checkpoint_keys: set[str] = field(
        default_factory=set,
        compare=False,
        repr=False,
    )


def checkpoint_event_key(agent_run_id: str, message_index: int) -> str:
    """构造 REST 列表与 Workflow 事件共用的稳定 checkpoint 关联键。"""
    return f"{agent_run_id}:{message_index}"


def drain_checkpoint_events(scope: CheckpointCaptureScope) -> list[Any]:
    """取出作用域内等待注入 Workflow 流的 checkpoint 事件。"""
    events = list(scope.pending_events)
    scope.pending_events.clear()
    return events


checkpoint_capture_scope: ContextVar[CheckpointCaptureScope | None] = ContextVar(
    "checkpoint_capture_scope", default=None
)

_StreamItem = TypeVar("_StreamItem")


async def iterate_with_checkpoint_capture_scope(
    stream: AsyncIterator[_StreamItem],
    scope: CheckpointCaptureScope,
) -> AsyncIterator[Any]:
    """在 checkpoint 作用域内推进异步流，并在对外产出事件前恢复上下文。

    Args:
        stream: 需要在 checkpoint 作用域内消费的异步流。
        scope: 首次推进流时使用的 checkpoint 捕获作用域。

    Returns:
        原异步流产出的事件。

    内层 hook 可能替换作用域（例如关闭一次性 HITL finalizer 标志），因此每次
    ``__anext__`` 后都保留最新值供下一次推进使用。token 不跨越对外 ``yield``，
    避免生成器被其他 Task 回收时在不同 Context 中 reset。
    """
    current_scope: CheckpointCaptureScope | None = scope
    while True:
        event: _StreamItem | None = None
        stopped = False
        token = checkpoint_capture_scope.set(current_scope)
        try:
            try:
                event = await stream.__anext__()
            except StopAsyncIteration:
                stopped = True
            current_scope = checkpoint_capture_scope.get()
        finally:
            checkpoint_capture_scope.reset(token)
        if current_scope is not None:
            for checkpoint_event in drain_checkpoint_events(current_scope):
                yield checkpoint_event
        if stopped:
            return
        yield event


class CheckpointRestoreDescriptor(BaseModel):
    """可跨 API 与 background task 传递的脱敏恢复描述。"""

    model_config = ConfigDict(extra="forbid", frozen=True)

    workflow_id: str
    workflow_session_id: str
    source_workflow_run_id: str
    source_agent_session_id: str
    source_agent_run_id: str
    source_message_index: int = Field(gt=0)
    target_workflow_run_id: str
    target_agent_run_id: str
    mode: Literal["fork", "regenerate"] = "fork"
    continuation_text: str | None = None

    def public_lineage(self) -> dict[str, Any]:
        """返回允许写入 Workflow metadata 的 lineage。"""
        return {
            "mode": self.mode,
            "source_workflow_run_id": self.source_workflow_run_id,
            "source_agent_run_id": self.source_agent_run_id,
            "source_message_index": self.source_message_index,
            "agent_run_id": self.target_agent_run_id,
        }


@dataclass(frozen=True, slots=True)
class CheckpointRestoreRuntime:
    """仅存在于目标 background task 的已校验恢复运行态。"""

    descriptor: CheckpointRestoreDescriptor
    semantic_state: CheckpointSemanticStateV1
    source_agent_run: RunOutput
    resolved_model: Any = None


checkpoint_restore_runtime: ContextVar[CheckpointRestoreRuntime | None] = ContextVar(
    "checkpoint_restore_runtime", default=None
)


def has_pending_hitl(run_output: RunOutput) -> bool:
    """判断 checkpoint 边界是否仍含暂停或未解决的 HITL。"""
    requirements_by_tool_id = {
        getattr(getattr(requirement, "tool_execution", None), "tool_call_id", None): requirement
        for requirement in (run_output.requirements or [])
    }
    for tool in run_output.tools or []:
        if bool(getattr(tool, "requires_confirmation", False)) and getattr(
            tool, "confirmed", None
        ) is None:
            return True
        if bool(getattr(tool, "requires_user_input", False)) and not bool(
            getattr(tool, "answered", False)
        ):
            return True
        if bool(getattr(tool, "external_execution_required", False)):
            requirement = requirements_by_tool_id.get(
                getattr(tool, "tool_call_id", None)
            )
            is_resolved = getattr(requirement, "is_resolved", None)
            if requirement is None or not (
                is_resolved() if callable(is_resolved) else bool(is_resolved)
            ):
                return True
    for requirement in run_output.requirements or []:
        is_resolved = getattr(requirement, "is_resolved", None)
        resolved = is_resolved() if callable(is_resolved) else bool(is_resolved)
        if not resolved:
            return True
    return False


def validate_checkpoint_boundary(run_output: RunOutput, message_index: int) -> None:
    """校验 marker、tool 对完整性及 HITL 状态。"""
    messages = run_output.messages or []
    if message_index <= 0 or message_index > len(messages):
        raise ValueError(f"message_index must be between 1 and {len(messages)}")
    if getattr(messages[message_index - 1], "checkpoint_status", None) is None:
        raise ValueError("message_index is not a persisted checkpoint marker")
    if safe_truncation_index(messages, message_index) != message_index:
        raise ValueError("message_index would split a tool call/result exchange")
    referenced_tool_ids: set[str] = set()
    for message in messages[:message_index]:
        if tool_call_id := getattr(message, "tool_call_id", None):
            referenced_tool_ids.add(tool_call_id)
        for tool_call in getattr(message, "tool_calls", None) or []:
            tool_call_id = (
                tool_call.get("id")
                if isinstance(tool_call, dict)
                else getattr(tool_call, "id", None)
            )
            if tool_call_id:
                referenced_tool_ids.add(tool_call_id)
    boundary = copy.copy(run_output)
    boundary.tools = [
        tool
        for tool in (run_output.tools or [])
        if getattr(tool, "tool_call_id", None) in referenced_tool_ids
    ]
    boundary.requirements = [
        requirement
        for requirement in (run_output.requirements or [])
        if getattr(getattr(requirement, "tool_execution", None), "tool_call_id", None)
        in referenced_tool_ids
    ]
    if has_pending_hitl(boundary):
        raise ValueError("checkpoint contains unresolved HITL requirements")


async def build_checkpoint_run(
    source: RunOutput,
    descriptor: CheckpointRestoreDescriptor,
) -> RunOutput:
    """从来源 transcript 的安全前缀创建全新的 Agent run。"""
    validate_checkpoint_boundary(source, descriptor.source_message_index)
    restored = copy.deepcopy(source)
    restored.run_id = descriptor.target_agent_run_id
    restored.parent_run_id = descriptor.target_workflow_run_id
    # 只保留安全前缀里的普通历史；能力注入、不应继承的消息由历史投影在 CHECKPOINT 边界剔除。
    projected = await project_history(
        SessionDocument(runs=[RunDocument(
            messages=list(restored.messages or [])[: descriptor.source_message_index],
        )]),
        StateProjection.CHECKPOINT,
        RunIdentity(
            workflow_run_id=descriptor.target_workflow_run_id,
            session_id=descriptor.workflow_session_id,
        ),
    )
    restored.messages = projected.runs[0].messages

    referenced_tool_ids: set[str] = set()
    for message in restored.messages:
        tool_call_id = getattr(message, "tool_call_id", None)
        if tool_call_id:
            referenced_tool_ids.add(tool_call_id)
        for tool_call in getattr(message, "tool_calls", None) or []:
            value = (
                tool_call.get("id")
                if isinstance(tool_call, dict)
                else getattr(tool_call, "id", None)
            )
            if value:
                referenced_tool_ids.add(value)
    restored.tools = [
        tool
        for tool in (restored.tools or [])
        if getattr(tool, "tool_call_id", None) in referenced_tool_ids
    ]
    restored.requirements = None
    restored.content = None
    restored.content_type = None
    restored.reasoning_content = None
    restored.reasoning_steps = None
    restored.reasoning_messages = None
    restored.images = None
    restored.videos = None
    restored.audio = None
    restored.files = None
    restored.response_audio = None
    restored.citations = None
    restored.references = None
    restored.followups = None
    restored.events = None
    restored.metrics = RunMetrics()
    restored.metrics.start_timer()
    restored.created_at = int(time())
    restored.status = RunStatus.running
    restored.last_checkpoint_at_message_index = None
    restored.forked_from_run_id = descriptor.source_agent_run_id
    restored.forked_from_message_index = descriptor.source_message_index
    restored.regenerated_from = (
        descriptor.source_agent_run_id if descriptor.mode == "regenerate" else None
    )
    return restored


def overlay_checkpoint_state(
    shared_state: dict[str, Any],
    semantic_state: CheckpointSemanticStateV1,
    workflow_run_id: str,
) -> dict[str, Any]:
    """在 Workflow 当前安全 state 上覆盖 checkpoint 所拥有的字段。"""
    toolkit_state = semantic_state.task_toolkit_state.model_dump(mode="json")
    toolkit_state["trace_id"] = workflow_run_id
    # 传播当前会话的稳定请求标识，使恢复后的 toolkit_state.request_trace_id 与
    # 会话内一致，_reset_plan_if_new_request 不会把恢复的计划误当作新请求重置。
    # shared_state 缺该 key（如兜底调用点）时置空，走迁移分支（不重置、回填）。
    toolkit_state["request_trace_id"] = shared_state.get("request_trace_id", "")
    shared_state["task_toolkit_state"] = toolkit_state
    shared_state["trace_id"] = workflow_run_id
    shared_state["_workflow_run_id"] = workflow_run_id
    shared_state.pop("_active_task_context", None)
    clear_usage(shared_state)
    shared_state["_eval_plan_snapshots"] = []
    shared_state["_eval_loop_iterations"] = []
    shared_state["_eval_loop_meta"] = {}
    # 新 root 不继承源的记忆提供内部载体（design D8）：``_memory`` 信封与
    # ``_memory_main_targets`` 目标清单都按统一登记表剔除。用 ``scrub`` 而不是逐个 pop
    # 顶层的理由与 afork_session 相同——内部载体可能被嵌套在自由结构里，顶层清理只挡
    # 得住最直白的那一种。``_user_memories``（旧纠正记忆）不在登记表里，作为普通业务态
    # 保留；活字典的对象身份也保持（调用方后续仍写同一个 dict）。
    cleaned = project_data_sync(shared_state, StateProjection.CHECKPOINT)
    if cleaned is not shared_state:
        shared_state.clear()
        shared_state.update(cleaned)
    return shared_state


__all__ = [
    "CHECKPOINT_SCHEMA_VERSION",
    "CheckpointCaptureScope",
    "CheckpointRestoreDescriptor",
    "CheckpointRestoreRuntime",
    "CheckpointSemanticStateV1",
    "TaskPlanStepCheckpointV1",
    "TaskStepResultCheckpointV1",
    "TaskToolkitCheckpointStateV1",
    "build_checkpoint_run",
    "capture_semantic_state",
    "checkpoint_event_key",
    "checkpoint_capture_scope",
    "checkpoint_restore_runtime",
    "drain_checkpoint_events",
    "has_pending_hitl",
    "iterate_with_checkpoint_capture_scope",
    "overlay_checkpoint_state",
    "validate_checkpoint_boundary",
]
