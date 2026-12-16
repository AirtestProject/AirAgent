# coding=utf-8
"""数字员工直连代理 Agent。"""

from __future__ import annotations

import json
from contextlib import aclosing, nullcontext
from typing import Any, AsyncIterator
from uuid import uuid4

import httpx
from agno.agent import Agent
from agno.exceptions import RemoteServerUnavailableError, RunCancelledException
from agno.run.agent import RunEvent, RunOutput
from agno.run.team import TeamRunEvent
from agno.run.base import RunStatus
from agno.utils.log import log_error, log_warning
from pydantic import BaseModel

from digital_worker import (
    DIRECT_PLAN_ID,
    DIRECT_PLAN_STEP_ID,
    SYNTHETIC_FIELD,
    SYNTHETIC_FOLLOW_UP,
    UPSTREAM_CONTEXT_SESSION_KEY,
    DigitalWorker,
    DigitalWorkerTerminalState,
    LOOP_DIRECT_AGENT_INFO_KEY,
    LOOP_DIRECT_INSTRUCTION_KEY,
    LOOP_DIRECT_PLAN_DISPLAY_KEY,
    build_followup_instruction,
    build_remote_hitl_review,
    build_upstream_context,
    describe_error,
    followup_step_id,
    resolve_follow_up_worker,
)
from digital_worker.recovery import ErrorKind, classify_exception
from digital_worker.ids import extract_real_run_id
from extensions.lifecycle import notify_context_handoff, notify_worker_succeeded
from registry.store import InMemoryAgentStore
from schema.agent_info import AgentInfo
from schema.task import InputPart, TaskActivityTracker, TaskContext, TaskHITLInfo
from schema.task_events import (
    PlanStepCompletedEvent,
    PlanStepStartedEvent,
    PlanUpdatedEvent,
    RemoteAgentHITLRequestEvent,
)
from schema.workflow_events import PlanExecutorEvent
from utils.cancel_registry import get_cancel_registry
from billing.models import LOOP_AGENT_SCOPE, TokenUsageScope
from billing.service import begin_run
from utils.graceful_shutdown import (
    GracefulShutdownManager,
    build_remote_task_metadata,
)
from workflow.task_activity import sync_task_activity
from workflow.agent_filter import extract_project_name, extract_user_identifier
from workflow.loop_plan_event_adapter import (
    PlanStepBookkeeping,
    step_id_of,
    to_plan_executor_node_completed,
    to_plan_executor_node_started,
)


# 直连数字员工执行超时在 RunOutput.content 中嵌入的标识前缀，
# 供 _run_direct_stream 识别 timeout 并标注 PlanStepCompletedEvent(status="timeout")。
# 直连无 plan step 状态机，仅做状态标注（禁重试只在编排 plan step 层）。
_DIRECT_TIMEOUT_PREFIX = "[执行超时]"


class DigitalWorkerProxyAgent(Agent):
    """代理 loop 编排或数字员工直连，使直连路径也支持 Workflow HITL。"""

    def __init__(
        self,
        *,
        loop_agent: Agent,
        agent_store: InMemoryAgentStore,
        graceful_shutdown_manager: GracefulShutdownManager | None = None,
    ) -> None:
        self._loop_agent = loop_agent
        self._agent_store = agent_store
        self._graceful_shutdown_manager = graceful_shutdown_manager
        self._workflow_id: str | None = None
        self._activity_trackers_by_session: dict[str, TaskActivityTracker] = {}
        super().__init__(
            id="digital_worker_proxy_agent",
            name="Digital Worker",
            description="代理 loop 编排智能体或直连数字员工。",
            db=getattr(loop_agent, "db", None),
            store_media=False,
            store_tool_messages=True,
            store_history_messages=True,
            debug_mode=getattr(loop_agent, "debug_mode", False),
        )

    def bind_workflow(self, workflow_id: str) -> None:
        """绑定拥有当前代理 Agent 的顶层 Workflow。"""
        if not workflow_id:
            raise ValueError("workflow_id is required")
        self._workflow_id = workflow_id

    def _checkpoint_workflow_id(self, run_context: Any) -> str:
        """解析 checkpoint 所属 Workflow ID，兼容 Agno HTTP 后台路径缺字段。"""
        return str(
            getattr(run_context, "workflow_id", None)
            or self._workflow_id
            or ""
        )

    def arun(
        self,
        input=None,
        *,
        session_id=None,
        session_state=None,
        stream=None,
        stream_events=None,
        user_id=None,
        yield_run_output: bool = False,
        **kwargs,
    ):
        """根据 session_state 中的路由信息代理执行。"""
        return self._arun_stream(
            input=input,
            session_id=session_id,
            session_state=session_state,
            stream_events=stream_events,
            user_id=user_id,
            yield_run_output=yield_run_output,
            **kwargs,
        )

    async def _arun_stream(
        self,
        *,
        input: Any,
        session_id: str | None,
        session_state: dict[str, Any] | None,
        stream_events: bool | None,
        user_id: str | None,
        yield_run_output: bool,
        **kwargs,
    ) -> AsyncIterator[Any]:
        session_state = session_state or {}
        workflow_run_id = self._workflow_run_id_from_kwargs(kwargs, session_state)
        from utils.workflow_checkpoint import checkpoint_restore_runtime

        restore_runtime = checkpoint_restore_runtime.get()
        # 兜底：当 OrchestrationWorkflow 直接走 _arun_stream（绕过 _prepare_loop_agent_input）
        # 时 session_state 可能缺少 _workflow_run_id；这里从 run_context 兜底注入，
        # 保证下游 handle_remote_hitl 能读取到顶层工作流 run_id。
        if workflow_run_id and not session_state.get("_workflow_run_id"):
            session_state["_workflow_run_id"] = workflow_run_id
        if restore_runtime is not None:
            descriptor = restore_runtime.descriptor
            if (
                descriptor.workflow_session_id != session_id
                or descriptor.target_workflow_run_id != workflow_run_id
            ):
                raise RuntimeError("checkpoint restore runtime does not match workflow run")
            # Runtime 只负责把恢复态送到真实主 Agent；在调用子任务前立即消费。
            checkpoint_restore_runtime.set(None)
            from utils.workflow_checkpoint import (
                CheckpointCaptureScope,
                build_checkpoint_run,
                iterate_with_checkpoint_capture_scope,
                overlay_checkpoint_state,
            )
            from db.agent_run_checkpoint import get_repository

            overlay_checkpoint_state(
                session_state,
                restore_runtime.semantic_state,
                descriptor.target_workflow_run_id,
            )
            restored_run = await build_checkpoint_run(
                restore_runtime.source_agent_run,
                descriptor,
            )
            restored_run.session_id = descriptor.source_agent_session_id
            restored_run.session_state = session_state
            restored_agent = self._loop_agent.clone_for_checkpoint_continue(
                model=restore_runtime.resolved_model
            )
            scope = CheckpointCaptureScope(
                workflow_id=descriptor.workflow_id,
                workflow_session_id=descriptor.workflow_session_id,
                workflow_run_id=descriptor.target_workflow_run_id,
                agent_session_id=descriptor.source_agent_session_id,
                agent_run_id=descriptor.target_agent_run_id,
                step_name="loop_execute",
                main_agent=restored_agent,
                repository=get_repository(),
            )
            cancel_registry = get_cancel_registry()
            await cancel_registry.register_child(
                descriptor.target_workflow_run_id,
                descriptor.target_agent_run_id,
            )
            try:
                stream = restored_agent.acontinue_from_checkpoint(
                    run_response=restored_run,
                    session_state=session_state,
                    workflow_id=descriptor.workflow_id,
                    workflow_run_id=descriptor.target_workflow_run_id,
                    continuation_text=descriptor.continuation_text,
                    user_id=user_id,
                    stream_events=stream_events,
                )
                adapted_stream = self._adapt_plan_events(
                    stream,
                    session_id=session_id,
                    workflow_run_id=workflow_run_id,
                    session_state=session_state,
                )
                async for event in iterate_with_checkpoint_capture_scope(
                    adapted_stream,
                    scope,
                ):
                    yield event
            finally:
                await cancel_registry.unregister_child(
                    descriptor.target_workflow_run_id,
                    descriptor.target_agent_run_id,
                )
            return
        if direct_agent_info := session_state.get(LOOP_DIRECT_AGENT_INFO_KEY):
            agent_info = AgentInfo.model_validate(direct_agent_info)
            instruction = str(session_state.get(LOOP_DIRECT_INSTRUCTION_KEY) or self._extract_text(input))
            plan_display = str(session_state.get(LOOP_DIRECT_PLAN_DISPLAY_KEY) or instruction)
            session_state.pop(LOOP_DIRECT_AGENT_INFO_KEY, None)
            session_state.pop(LOOP_DIRECT_INSTRUCTION_KEY, None)
            session_state.pop(LOOP_DIRECT_PLAN_DISPLAY_KEY, None)
            session_state.pop("_session_agents", None)
            stream = self._run_direct_stream(
                agent_info=agent_info,
                instruction=instruction,
                plan_display=plan_display,
                task_context=self._to_task_context(input, session_id, user_id),
                session_state=session_state,
                stream_events=stream_events,
                yield_run_output=yield_run_output,
                **kwargs,
            )
            # 公开入口关闭时逐层关闭子流，不能等待异步生成器回收才释放 HITL 租约。
            async with aclosing(stream), aclosing(self._adapt_plan_events(
                stream,
                session_id=session_id,
                workflow_run_id=workflow_run_id,
                session_state=session_state,
                # 直连路径的模型请求由 runtime 层以 remote_worker scope 收集，
                # 此处不重复收集。
                collect_scope=None,
            )) as adapted:
                async for event in adapted:
                    yield event
            return

        loop_session_id = f"{session_id}:loop" if session_id and not str(session_id).endswith(":loop") else session_id
        from db.agent_run_checkpoint import get_repository
        from utils.workflow_checkpoint import (
            CheckpointCaptureScope,
            iterate_with_checkpoint_capture_scope,
        )

        run_context = kwargs.get("run_context")
        scope = CheckpointCaptureScope(
            workflow_id=self._checkpoint_workflow_id(run_context),
            workflow_session_id=str(session_id or ""),
            workflow_run_id=str(workflow_run_id or ""),
            agent_session_id=str(loop_session_id or ""),
            agent_run_id="",
            step_name="loop_execute",
            main_agent=self._loop_agent,
            repository=get_repository(),
        )
        stream = self._loop_agent.arun(
            input,
            session_id=loop_session_id,
            session_state=session_state,
            user_id=user_id,
            stream=True,
            stream_events=stream_events,
            yield_run_output=yield_run_output,
            **kwargs,
        )
        adapted_stream = self._adapt_plan_events(
            stream,
            session_id=session_id,
            workflow_run_id=workflow_run_id,
            session_state=session_state,
        )
        async for event in iterate_with_checkpoint_capture_scope(
            adapted_stream,
            scope,
        ):
            # token 落库已集中到 calculate_token_cost 步骤（从 session_state 读
            # per-request 数据），事件流不再做记账。事件直接透传给前端。
            yield event

    async def _adapt_plan_events(
        self,
        stream: AsyncIterator[Any],
        *,
        session_id: str | None,
        workflow_run_id: str | None = None,
        session_state: dict[str, Any] | None = None,
        collect_scope: TokenUsageScope | None = LOOP_AGENT_SCOPE,
    ) -> AsyncIterator[Any]:
        """将 loop Agent 的计划步骤事件提前转换为 Workflow 事件。

        Agno Workflow 在将 Agent 事件广播到 WebSocket 前会先调用
        ``Step._enrich_event_with_context``，该逻辑会把 Agent 事件上的
        ``step_id`` 覆盖为 Workflow step_id。这里在进入 Workflow 事件管道前
        完成转换，避免 ``PlanStepStarted`` 原样推送给前端，也避免丢失计划
        步骤 ID。

        与 ``OrchestrationWorkflow._adapt_loop_workflow_events`` 共享
        ``PlanStepBookkeeping`` / ``to_plan_executor_node_*`` 工具，保证
        步骤 description 提取与节点事件构造规则只有一份实现。

        ``session_state``：当前 workflow run 的 session_state，用于取得本 run 的
        ``RunUsage``；每次模型请求完成事件的 token 数据都记录到该 run 的账本，
        供后续 ``calculate_token_cost`` 步骤集中算费落库。

        ``collect_scope``：收集 per-request token 时的来源 scope。loop 主 Agent
        路径传 ``loop_agent``（主 Agent 本地模型请求）；直连数字员工路径传
        ``None``——直连路径的模型请求由 ``digital_worker.stream_observers`` 层以
        ``remote_worker`` scope 收集，避免在此重复收集。
        """
        bookkeeping = PlanStepBookkeeping()
        activity_tracker = TaskActivityTracker()
        final_output: RunOutput | None = None
        started = False
        completed = False
        cancelled = False
        cancel_registry = get_cancel_registry()

        async def _check_workflow_cancelled() -> bool:
            """检测顶层工作流是否已被取消。

            ``acancel_run`` 仅把 workflow 的 run_id 标记为 cancelled，
            loop 主 Agent 的 run_id 与之不同，因此 agno 框架的 ``RunCancelledEvent``
            不会自动出现在本流中。本方法直接查询 cancel_registry，使
            ``_adapt_plan_events`` 能在工作流取消后立刻停止把"running" /
            "review" 状态同步给前端，避免 cancelled 状态被覆盖。
            """
            if not workflow_run_id:
                return False
            try:
                return await cancel_registry.is_parent_cancelled(workflow_run_id)
            except Exception:  # noqa: BLE001
                return False

        def _ensure_step_started(step_id: str) -> None:
            """活动跟踪兜底：尚未登记的 step_id 在到达 HITL/Completed 前补一次开始。"""
            if step_id and not activity_tracker.has_step(step_id):
                activity_tracker.on_step_started(
                    step_id,
                    bookkeeping.agent_of(step_id),
                    bookkeeping.description_of(step_id),
                )

        # 本轮有效 run_id 集合：主 loop 与工具透传的子 Agent run 在 RunStarted 时
        # 登记，用于过滤跨轮重放/残留事件——其 run_id 不在本轮集合中，不应计入本轮
        # token 开销。子 Agent 的模型请求事件同样计入本轮 token（由 calculate_token_cost
        # 统一落库），故不区分 run_id 前缀，只需保证该 run 确实在本轮启动过。
        # 集合为空（尚未捕获任何 RunStarted）时退化为全收，保持原行为不丢数据。
        current_run_ids: set[str] = set()

        # 本 run 的计费上下文：只有本路径负责采集时创建（直连路径 collect_scope=None，
        # 由 digital_worker.stream_observers 以 remote_worker 采集）。run id 缺失属于装配异常：
        # 跳过记账但明确告警，不再按"空标记"隐式归入本轮。
        usage = None
        if collect_scope is not None:
            if session_state is not None and workflow_run_id:
                usage = begin_run(session_state, run_id=workflow_run_id)
            else:
                log_error(
                    "token 采集跳过：缺少 session_state 或 workflow run id "
                    f"session_id={session_id}"
                )

        while True:
            # 用 while+__anext__ 替代 async for，以在 stream 抛异常时兜底 sync 终态：
            # _stream_remote_direct 只归一化 httpx 类异常，agno 流解析（JSONDecodeError
            # 等）等非 httpx 异常会逃逸到此；原 async for 下流末 fallback 永不执行，
            # 后端停留在 running。此处 re-raise 前补一次终态 sync。下方 body 逻辑不变。
            try:
                event = await stream.__anext__()
            except StopAsyncIteration:
                break
            except RunCancelledException:
                # 主动取消报 cancelled，避免被误报为 error（取消优先语义，与
                # _handle_run_cancelled 一致，timestamp 更晚者胜出）。
                sync_task_activity(
                    session_id, activity_tracker, override_status="cancelled"
                )
                raise
            except Exception:
                # 异常兜底：re-raise 前补终态 sync，确保后端不卡 running。
                _is_cancelled = cancelled
                if not _is_cancelled:
                    try:
                        _is_cancelled = await _check_workflow_cancelled()
                    except Exception:  # noqa: BLE001
                        _is_cancelled = False
                sync_task_activity(
                    session_id,
                    activity_tracker,
                    override_status="cancelled" if _is_cancelled else "error",
                )
                raise

            if isinstance(event, RunOutput):
                final_output = event
                continue

            event_name = getattr(event, "event", "")
            # 捕获本轮所有 run（主 loop + 工具透传的子 Agent）的 run_id。
            # RunStarted 是 agno 每个 run 的首个事件（见 loop_orchestration_agent.arun
            # 对 super().arun() 的透传 yield），故在任意 ModelRequestCompleted 之前
            # 就已登记该 run_id；多个 run 各自登记，供下方收集时按本轮 run_id 过滤。
            if event_name == RunEvent.run_started.value:
                _evt_run_id = getattr(event, "run_id", None)
                if _evt_run_id:
                    current_run_ids.add(_evt_run_id)
            # 每次模型请求完成事件：收集 per-request token 数据到本 run 的账本，
            # 供 calculate_token_cost 步骤集中算费落库（不在事件流里算费）。
            # 事件仍正常向下透传给前端，这里仅旁路收集。
            # usage=None 时跳过（直连路径由 runtime 层以 remote_worker 收集）。
            # 仅收集本轮登记过 run_id 的事件（run_id 在本轮 RunStarted 集合中）；
            # run_id 不符的是跨轮重放/残留事件，跳过以避免把上一轮 token 计入本轮
            # （步骤返回值与 DB 都只记本轮）。子 Agent 透传事件同样登记过 run_id，
            # 会被正常收集，由 calculate_token_cost 统一落库（不重复：子 Agent 工具
            # 内不再直接记账）。
            # 远程数字员工转发来的事件也必须跳过：它们的 token 已由
            # ``digital_worker.stream_observers`` 以 scope="remote_worker" 记过一次，这里再记
            # scope="loop_agent" 会让同一次请求双倍计费（见 schema.remote_events）。
            if (
                usage is not None
                and collect_scope is not None
                and event_name in (
                    RunEvent.model_request_completed.value,
                    TeamRunEvent.model_request_completed.value,
                )
                and (
                    not current_run_ids
                    or getattr(event, "run_id", None) in current_run_ids
                )
            ):
                usage.collect(
                    event,
                    scope=collect_scope,
                    agent_id=getattr(self._loop_agent, "id", None)
                    or getattr(self._loop_agent, "name", "loop_orchestration_agent"),
                )
            if event_name == RunEvent.run_cancelled.value:
                cancelled = True
            # 顶层工作流被 ``/cancel`` 触发后，agno cancellation manager 中
            # workflow_run_id 已标记为 cancelled。loop 主 Agent run_id 与之
            # 不同，框架不会自动派发 RunCancelledEvent；这里在事件消费边界
            # 主动查询，确保后续同步逻辑不会覆盖 ``acancel_run`` 已经写入
            # 的 cancelled 状态。
            if not cancelled and await _check_workflow_cancelled():
                cancelled = True

            # 忽略空的RunContent和TeamRunContent事件
            if event_name == RunEvent.run_content.value or event_name == TeamRunEvent.run_content.value:
                if getattr(event, "content", "") == "" and getattr(event, "reasoning_content", "") == "":
                    continue

            if not started:
                started = True
                yield PlanExecutorEvent(
                    custom_event="PlanExecutorStarted",
                    created_at=getattr(event, "created_at", None),
                    run_id=workflow_run_id,
                )

            custom_event = getattr(event, "custom_event", "")
            if custom_event == "PlanUpdated":
                bookkeeping.remember(event)
                yield event
                continue

            if custom_event == "RemoteAgentHITLRequest":
                step_id = step_id_of(event)
                review = self._build_remote_hitl_review(event)
                if step_id:
                    _ensure_step_started(step_id)
                    activity_tracker.on_step_paused(step_id, review=review)
                if not cancelled:
                    sync_task_activity(
                        session_id,
                        activity_tracker,
                        override_status="review",
                        review=review,
                    )
                yield event
                continue

            if custom_event == "RemoteAgentHITLResumed":
                step_id = step_id_of(event)
                if step_id:
                    _ensure_step_started(step_id)
                    activity_tracker.on_step_resumed(step_id)
                if not cancelled:
                    sync_task_activity(session_id, activity_tracker, override_status="running")
                yield event
                continue

            if custom_event == "PlanExecutorNodeStarted":
                step_id = str(getattr(event, "plan_id", "") or "")
                bookkeeping.set_status(step_id, "running")
                activity_tracker.on_step_started(
                    step_id,
                    bookkeeping.agent_of(step_id),
                    bookkeeping.description_of(step_id),
                )
                if not cancelled:
                    sync_task_activity(session_id, activity_tracker)
                yield event
                continue

            if custom_event == "PlanExecutorNodeCompleted":
                step_id = str(getattr(event, "plan_id", "") or "")
                step_status = getattr(event, "node_status", "") or ""
                _ensure_step_started(step_id)
                activity_tracker.on_step_completed(
                    step_id,
                    "completed" if step_status != "failed" else "error",
                )
                bookkeeping.set_status(
                    step_id,
                    "completed" if step_status != "failed" else "error",
                )
                if not cancelled:
                    sync_task_activity(session_id, activity_tracker, override_status="running")
                yield event
                yield bookkeeping.build_plan_updated_event(run_id=workflow_run_id)
                continue

            if custom_event == "PlanStepStarted":
                step_id = step_id_of(event)
                bookkeeping.set_status(step_id, "running")
                activity_tracker.on_step_started(
                    step_id,
                    bookkeeping.agent_of(step_id),
                    bookkeeping.description_of(step_id),
                )
                if not cancelled:
                    sync_task_activity(session_id, activity_tracker)
                yield to_plan_executor_node_started(
                    step_id=step_id,
                    bookkeeping=bookkeeping,
                    created_at=getattr(event, "created_at", None),
                    run_id=workflow_run_id,
                )
                continue

            if custom_event == "PlanStepCompleted":
                step_id = step_id_of(event)
                step_status = getattr(event, "status", "") or ""
                _ensure_step_started(step_id)
                # PlanStepCompletedEvent.status（"succeeded"/"failed"/"timeout"/
                # "cancelled"）映射到 tracker 的 step 状态（"completed"/"error"/
                # "cancelled"）。cancelled 单独处理，区别于 failed——前者是主动取消，
                # 后者是执行失败。
                if step_status == "cancelled":
                    _tracker_status = "cancelled"
                elif step_status == "failed":
                    _tracker_status = "error"
                else:
                    _tracker_status = "completed"
                activity_tracker.on_step_completed(step_id, _tracker_status)
                bookkeeping.set_status(
                    step_id,
                    _tracker_status,
                )
                if not cancelled:
                    sync_task_activity(session_id, activity_tracker, override_status="running")
                yield to_plan_executor_node_completed(
                    step_id=step_id,
                    bookkeeping=bookkeeping,
                    node_status=getattr(event, "status", None),
                    created_at=getattr(event, "created_at", None),
                    run_id=workflow_run_id,
                    remote_run_id=getattr(event, "remote_run_id", None),
                )
                yield bookkeeping.build_plan_updated_event(run_id=workflow_run_id)
                continue

            if custom_event == "PlanExecutorCompleted":
                completed = True
                if not cancelled:
                    sync_task_activity(session_id, activity_tracker, override_status="completed")

            yield event

        if started and not completed and not getattr(final_output, "is_paused", False):
            final_status = "cancelled" if cancelled else "completed"
            # cancelled 时从 cancel_registry 取 reason（reaper 在 acancel_run 内
            # 写入，ContextVar 不跨协程故走注册表）。与第一次 _handle_run_cancelled
            # 的 reason 同源（均取自 get_cancel_reason()），保证两次上报 reason 一致。
            # completed 分支无 reason（正常完成）。现取而非在 436 行缓存：reason 在
            # 注册表持久存在，现取不会丢失，且避免局部变量生命周期复杂度。
            final_reason = ""
            if cancelled and workflow_run_id:
                try:
                    final_reason = await cancel_registry.get_cancel_reason(workflow_run_id)
                except Exception:  # noqa: BLE001
                    final_reason = ""
            sync_task_activity(
                session_id,
                activity_tracker,
                override_status=final_status,
                reason=final_reason,
            )
            # 消费完 reason 后清理，避免注册表残留。
            if cancelled and workflow_run_id:
                try:
                    await cancel_registry.drop_cancel_reason(workflow_run_id)
                except Exception:  # noqa: BLE001
                    pass
            yield PlanExecutorEvent(
                custom_event="PlanExecutorCompleted",
                run_id=workflow_run_id,
            )

        if final_output is not None:
            if getattr(final_output, "is_paused", False) and not cancelled:
                self._remember_activity_tracker(session_id, activity_tracker)
            yield final_output

    def pop_activity_tracker(self, session_id: str | None) -> TaskActivityTracker | None:
        """取出指定会话最近一次 loop 代理活动快照。"""
        if not session_id:
            return None
        return self._activity_trackers_by_session.pop(session_id, None)

    def _remember_activity_tracker(
        self,
        session_id: str | None,
        activity_tracker: TaskActivityTracker,
    ) -> None:
        """缓存暂停时的活动快照，供 Workflow 层补充 HITL review 数据。"""
        if not session_id:
            return
        self._activity_trackers_by_session[session_id] = activity_tracker

    @staticmethod
    def _workflow_run_id_from_kwargs(
        kwargs: dict[str, Any],
        session_state: dict[str, Any] | None = None,
    ) -> str | None:
        """从 Workflow 注入的 run_context 中读取外层 workflow run_id。"""
        if session_state:
            workflow_run_id = session_state.get("_workflow_run_id")
            if isinstance(workflow_run_id, str) and workflow_run_id:
                return workflow_run_id
        run_context = kwargs.get("run_context")
        for value in (
            getattr(run_context, "workflow_run_id", None),
            getattr(run_context, "run_id", None),
        ):
            if isinstance(value, str) and value:
                return value
        return None

    async def _run_direct_stream(
        self,
        *,
        agent_info: AgentInfo,
        instruction: str,
        plan_display: str = "",
        task_context: TaskContext,
        session_state: dict[str, Any],
        stream_events: bool | None,
        yield_run_output: bool,
        **kwargs,
    ) -> AsyncIterator[Any]:
        _ = stream_events
        # agno 会把请求表单的额外字段放进 kwargs；追加步骤只由本函数按计划给出。
        kwargs.pop("followup_step", None)
        workflow_run_id = self._workflow_run_id_from_kwargs(kwargs, session_state)
        if workflow_run_id and not session_state.get("_workflow_run_id"):
            session_state["_workflow_run_id"] = workflow_run_id
        plan_id = DIRECT_PLAN_ID
        # 计划展示使用用户原始输入，而非传递到数字员工的完整提示词（可能含历史上下文总结）
        plan_display = plan_display or instruction
        # follow_up 单跳展开（design D3）：顺序步骤列表最长为 2 —— [A] 或 [A, B]。
        # B 的执行输入在 A 终态产出后、准入执行前按 [历史上下文] 模式物化（D5），
        # 同一份终稿同时整份覆盖进带外载荷（``upstream_context``）；
        # 列表长度为 1（未配置/自引用/不可用）时事件序列与既有单员工行为逐事件一致。
        steps, follow_notice = await self._build_direct_followup_steps(
            agent_info=agent_info,
            session_state=session_state,
            task_context=task_context,
        )
        yield PlanUpdatedEvent(
            run_id=workflow_run_id,
            plan_id=plan_id,
            goal=plan_display,
            steps=[
                {
                    "step_id": step["step_id"],
                    "description": step["description"] or plan_display,
                    "agent_id": step["agent_info"].agent_id,
                    "status": "pending",
                    "depends_on": [] if index == 0 else [steps[index - 1]["step_id"]],
                    **({SYNTHETIC_FIELD: SYNTHETIC_FOLLOW_UP} if step.get("synthetic") else {}),
                }
                for index, step in enumerate(steps)
            ],
        )

        final_output: RunOutput | None = None
        prev_output_text = ""
        for index, step in enumerate(steps):
            step_id = step["step_id"]
            if index == 0:
                step_instruction = instruction
            else:
                # 后置步骤输入：A 的完整终稿 + 用户原始输入作为当前任务，与手动
                # 跨员工切换下一轮的 [历史上下文] 注入同构（不经 LLM 撰写）。
                step_instruction = build_followup_instruction(
                    prev_output_text or "（前置数字员工未产生文本终稿）",
                    plan_display,
                )
                # 带外投递同一份历史：in-band 格式保持逐字不变（见 design D5），
                # 同时整份覆盖带外载荷，使后置员工读到的是前置员工的终稿，而不是
                # 本轮上游留给前置员工的那份历史。
                session_state[UPSTREAM_CONTEXT_SESSION_KEY] = build_upstream_context(
                    prev_output_text
                )
                # 上下文交接通知：本支与编排注入点同语义——项目代码把前置员工
                # A 的完整终稿按 ``[历史上下文]`` 注入了后置员工 B 的输入。
                # 门禁同 master：A 已完成（否则不会串跑）、终稿非空、B 与 A 不同
                # （自串跑不是跨员工交接）。与首轮注入点共用同一份幂等去重。
                producer_agent_id = steps[index - 1]["agent_info"].agent_id
                if prev_output_text and step["agent_info"].agent_id != producer_agent_id:
                    await notify_context_handoff(
                        session_state,
                        producer_agent=producer_agent_id,
                        consumer_agent=step["agent_info"].agent_id,
                        run_id=workflow_run_id or session_state.get("_workflow_run_id"),
                    )
            yield PlanStepStartedEvent(run_id=workflow_run_id, plan_id=plan_id, step_id=step_id)

            step_output: RunOutput | None = None
            remote_run_id: str | None = None
            async with aclosing(self._stream_remote_direct(
                agent_info=step["agent_info"],
                instruction=step_instruction,
                step_id=step_id,
                task_context=task_context,
                session_state=session_state,
                followup_step=bool(step.get("synthetic")),
                **kwargs,
            )) as remote_stream:
                async for event in remote_stream:
                    if isinstance(event, RunOutput):
                        step_output = event
                    else:
                        # 追踪远程智能体完成事件中的原始 remote_run_id
                        event_name = getattr(event, "event", "")
                        if event_name in {"RunCompleted", "TeamRunCompleted", "WorkflowCompleted"}:
                            rewritten_run_id = getattr(event, "run_id", "")
                            if rewritten_run_id:
                                wf_run_id = self._workflow_run_id_from_kwargs(
                                    kwargs,
                                    session_state,
                                )
                                remote_run_id = extract_real_run_id(
                                    rewritten_run_id,
                                    step_id or DIRECT_PLAN_STEP_ID,
                                    wf_run_id,
                                )
                        yield event

            step_output = step_output or self._empty_run_output(task_context.session_id)
            final_output = step_output
            if step_output.status == RunStatus.completed:
                status = "succeeded"
            elif step_output.status == RunStatus.cancelled:
                # 远程 cancelled 终态（如直连数字员工 HITL 超时被 reaper 取消）
                # 映射为 step 级 "cancelled"，区别于执行失败的 "failed"——前者是
                # 主动取消，后者是运行异常。_adapt_plan_events 据此把该 step 的
                # tracker 状态置为 cancelled，避免"整体 cancelled 但 agent 显示
                # error"的不一致。
                status = "cancelled"
            elif (
                step_output.content
                and _DIRECT_TIMEOUT_PREFIX in step_output.content
            ):
                status = "timeout"
            else:
                status = "failed"
            # 仅在宿主确认成功后通知订阅者，与编排路径保持同一判据。
            if status == "succeeded":
                await notify_worker_succeeded(
                    session_state,
                    step["agent_info"].agent_id,
                )
            yield PlanStepCompletedEvent(
                run_id=workflow_run_id,
                plan_id=plan_id,
                step_id=step_id,
                status=status,
                remote_run_id=remote_run_id,
            )
            prev_output_text = step_output.content or ""
            # 串跑准入（design D4）：仅前置 succeeded 才执行后置；failed/timeout/
            # cancelled（含顶层取消、HITL 超时被取消）一律不再串跑。
            if status != "succeeded":
                break

        # 后置不可用的用户可见提示（design D9）：随会话最终输出呈现，A 正常收尾。
        if follow_notice and final_output is not None:
            final_output.content = (final_output.content or "") + f"\n\n{follow_notice}"
        if yield_run_output and final_output is not None:
            yield final_output

    async def _build_direct_followup_steps(
        self,
        *,
        agent_info: AgentInfo,
        session_state: dict[str, Any],
        task_context: TaskContext,
    ) -> tuple[list[dict[str, Any]], str]:
        """按 follow_up 配置把直连路由展开为顺序步骤列表（单跳，最长 2 步）。

        后置员工解析走 ``agent_store``（直连路径 ``_arun_stream`` 已 pop 会话白名单，
        且白名单本就不是 follow-up 的授权依据——按 visible_scope 对当前用户判定）。
        不可用时不展开、返回用户可见提示，列表退化为 ``[A]``（现状行为）。

        Returns:
            tuple[list[dict], str]: 步骤列表（每项含 step_id/agent_info/instruction
            占位/description/synthetic 标记）与不可用提示文本。
        """
        steps: list[dict[str, Any]] = [
            {
                "step_id": DIRECT_PLAN_STEP_ID,
                "agent_info": agent_info,
                "description": "",  # A 步描述=计划展示（用户原始输入），由调用方填充
            }
        ]
        notice = ""
        if not agent_info.follow_up_worker_id:
            return steps, notice
        real_user_id = str(
            session_state.get("real_user_id") or task_context.user_id or ""
        )

        async def _lookup(agent_id: str) -> AgentInfo | None:
            try:
                return await self._agent_store.get(agent_id)
            except Exception as exc:  # noqa: BLE001
                log_warning(f"follow-up 直连解析回源 agent_store 失败 agent_id={agent_id}: {exc}")
                return None

        resolution = await resolve_follow_up_worker(
            agent_info,
            _lookup,
            project=extract_project_name(real_user_id or None),
            user_identifier=extract_user_identifier(real_user_id or None),
        )
        if resolution.status == "available" and resolution.worker is not None:
            steps.append(
                {
                    "step_id": followup_step_id(DIRECT_PLAN_STEP_ID),
                    "agent_info": resolution.worker,
                    "description": (
                        f"[系统追加] 数字员工 {agent_info.agent_id} 的 follow_up 配置"
                        f"要求其后自动串跑 {resolution.worker.agent_id}"
                    ),
                    "synthetic": True,
                }
            )
        elif resolution.status == "unavailable":
            notice = resolution.notice
        return steps, notice

    async def _stream_remote_direct(
        self,
        *,
        agent_info: AgentInfo,
        instruction: str,
        task_context: TaskContext,
        session_state: dict[str, Any],
        step_id: str = DIRECT_PLAN_STEP_ID,
        followup_step: bool = False,
        **kwargs: Any,
    ) -> AsyncIterator[Any]:
        """直连远程 AGNO 数字员工，复用统一执行与 HITL 恢复流程。

        本方法只负责：
        - 准备 ``DigitalWorker.arun`` 的输入；
        - 把 ``DigitalWorkerTerminalState`` 映射为直连路径对外暴露的 ``RunOutput``。

        ``followup_step`` 表示本步是否为系统合成的追加步骤，只交给本地扩展。

        网络与 HTTP 异常处理：
        - 远程 endpoint 不可达（DNS 失败 / 连接拒绝 / 超时）会被 agno 客户端封装成
          ``RemoteServerUnavailableError``；远程返回 4xx/5xx 会以 ``HTTPStatusError``
          抛出。这些异常如果直接外抛，会触发 agno Step 的自动重试或外层 ``on_error``
          兜底，叠加 ``_arun_stream`` 在调用前就 pop 掉直连路由标记的行为，会让重试
          回退到主 Agent，对用户造成"失败被静默掩盖"的误导。
        - draining 不再参与这里的异常处理：``register_task`` 已不再因 draining 抛
          ``DrainingError``（draining 只拒绝**新 run**，由准入闸门与 readiness 摘流
          负责），在途 run 的直连远程调用照常注册执行（design D3）。
        - 这里把异常归一化为 ``DigitalWorkerTerminalState(status="error")``，由
          ``_build_direct_terminal_output`` 转换成 ``RunStatus.error`` 的 RunOutput，
          再由 ``_run_direct_stream`` 输出 ``PlanStepCompletedEvent(status="failed")``，
          让前端在原直连步骤上展示明确的失败原因。
        """
        real_user_id = session_state.get("real_user_id")

        workflow_run_id = self._workflow_run_id_from_kwargs(kwargs, session_state)

        # 追踪完整调用，包括重试与人工等待；退出登记前先关闭事件流。
        tracking = nullcontext()
        if self._graceful_shutdown_manager is not None:
            metadata = build_remote_task_metadata(
                session_id=task_context.session_id,
                agent_id=agent_info.agent_id,
                node_id=step_id,
                source="loop-direct",
            )

            tracking = self._graceful_shutdown_manager.track_remote_task(metadata)

        # 可恢复错误自动重试由执行入口统一组织（直连路径无 plan 状态机，重试不可见）：
        # 每次重试重建 runnable 与 HTTP 调用；路由标记已在 _arun_stream 提前 pop，
        # 重试无需重进 _arun_stream。耗尽后异常由下方
        # except RemoteServerUnavailableError/HTTPStatusError/RequestError 兜底转为错误终态。
        stream = DigitalWorker(agent_info).arun(
            instruction,
            step_id=step_id,
            run_session_id=task_context.session_id,
            user_id=task_context.user_id,
            session_state=session_state,
            # 直连路径没有 agent 级别的 run_id，使用 workflow_run_id 作为 parent_run_id
            parent_run_id=workflow_run_id,
            workflow_run_id=workflow_run_id,
            timeout=kwargs.get("timeout"),
            remote_options=kwargs,
            entry="direct",
            followup_step=followup_step,
        )

        try:
            async with tracking, aclosing(stream):
                async for item in stream:
                    if isinstance(item, DigitalWorkerTerminalState):
                        yield self._build_direct_terminal_output(
                            terminal=item,
                            agent_info=agent_info,
                            instruction=instruction,
                            task_context=task_context,
                            workflow_run_id=workflow_run_id,
                            real_user_id=real_user_id,
                            step_id=step_id,
                        )
                        return
                    yield item
        except RemoteServerUnavailableError as exc:
            log_warning(
                "direct digital worker unavailable agent_id=%s endpoint=%s error=%s: %s",
                agent_info.agent_id,
                getattr(agent_info, "endpoint", ""),
                type(exc).__name__,
                exc,
            )
            yield self._build_direct_terminal_output(
                terminal=DigitalWorkerTerminalState(
                    status="error",
                    error_kind=classify_exception(exc).value,
                    error_message=str(exc),
                ),
                agent_info=agent_info,
                instruction=instruction,
                task_context=task_context,
                workflow_run_id=workflow_run_id,
                real_user_id=real_user_id,
                step_id=step_id,
            )
        except httpx.HTTPStatusError as exc:
            log_warning(
                "direct digital worker http error agent_id=%s endpoint=%s status=%s",
                agent_info.agent_id,
                getattr(agent_info, "endpoint", ""),
                exc.response.status_code if exc.response is not None else "?",
            )
            yield self._build_direct_terminal_output(
                terminal=DigitalWorkerTerminalState(
                    status="error",
                    error_kind=classify_exception(exc).value,
                    error_message=str(exc),
                ),
                agent_info=agent_info,
                instruction=instruction,
                task_context=task_context,
                workflow_run_id=workflow_run_id,
                real_user_id=real_user_id,
                step_id=step_id,
            )
        except httpx.RequestError as exc:
            # 兜底：覆盖 agno 客户端未包装为 RemoteServerUnavailableError 的网络错误，
            # 例如读响应阶段的 ReadError / RemoteProtocolError 等。
            # 必须带异常类型：httpx/anyio 的部分传输异常 str 为空（线上表现为
            # "error=" 后什么都没有），只打 str 会丢掉唯一的定位线索。
            log_warning(
                "direct digital worker request error agent_id=%s endpoint=%s error=%s: %s",
                agent_info.agent_id,
                getattr(agent_info, "endpoint", ""),
                type(exc).__name__,
                exc,
            )
            yield self._build_direct_terminal_output(
                terminal=DigitalWorkerTerminalState(
                    status="error",
                    error_kind=classify_exception(exc).value,
                    error_message=str(exc),
                ),
                agent_info=agent_info,
                instruction=instruction,
                task_context=task_context,
                workflow_run_id=workflow_run_id,
                real_user_id=real_user_id,
                step_id=step_id,
            )

    def _build_direct_terminal_output(
        self,
        *,
        terminal: DigitalWorkerTerminalState,
        agent_info: AgentInfo,
        instruction: str,
        task_context: TaskContext,
        workflow_run_id: str | None = None,
        real_user_id: str | None = None,
        step_id: str = DIRECT_PLAN_STEP_ID,
    ) -> RunOutput:
        """把数字员工 TerminalState 转换为代理对外暴露的 RunOutput。"""
        # 远程数字员工 token 落库已集中到 calculate_token_cost 步骤（从
        # session_state 读 per-request 数据，由流的用量观察者收集），
        # 此处不再在事件流里记账，避免重复落库。

        # 完成快照是权威材料：``None`` 才表示“无快照”，显式空串必须保留，
        # 不能用 truthiness 回退到可能已被流式增量拼接的累计值。
        last_content = (
            getattr(terminal.last_event, "content", None)
            if terminal.last_event is not None
            else None
        )
        final_content = (
            last_content if last_content is not None else terminal.accumulated_content
        )
        rewritten_run_id = getattr(terminal.last_event, "run_id", None)
        if not rewritten_run_id and terminal.remote_run_id:
            rewritten_run_id = (
                f"{step_id}:{terminal.remote_run_id}:{workflow_run_id}"
                if workflow_run_id
                else f"{step_id}:{terminal.remote_run_id}"
            )
        if terminal.status == "cancelled":
            return self._completed_output(
                content=self._format_direct_result(
                    status="FAILED",
                    error_message=terminal.error_message or "执行已取消",
                ),
                session_id=task_context.session_id,
                status=RunStatus.cancelled,
                agent_info=agent_info,
                instruction=instruction,
                run_id=rewritten_run_id,
                metrics_payload=terminal.metrics,
            )
        if terminal.status == "timeout":
            # 执行超时：agno 无 RunStatus.timeout，用 error；content 嵌入 _DIRECT_TIMEOUT_PREFIX
            # 供 _run_direct_stream 识别并标注 PlanStepCompletedEvent(status="timeout")。
            timeout_message = (
                f"{_DIRECT_TIMEOUT_PREFIX} "
                f"{terminal.error_message or '数字员工执行超时，长时间未返回运行事件'}"
            )
            return self._completed_output(
                content=self._format_direct_result(
                    status="FAILED",
                    error_message=timeout_message,
                ),
                session_id=task_context.session_id,
                status=RunStatus.error,
                agent_info=agent_info,
                instruction=instruction,
                run_id=rewritten_run_id,
                metrics_payload=terminal.metrics,
            )
        failed = terminal.status != "completed"
        # 已归类错误类型：用统一人类可读文案（原因 + 建议），底层异常作 detail 注入兜底；
        # error_kind 非空但 error_message 为空（如运行中断流 / 空流终态，无底层异常文本）
        # 同样走 describe_error——此前仅看 error_message，已归类的空文案终态会退化为
        # 泛化的"任务执行失败"，用户无法识别是网络断开 / 数字员工离线。
        # 未归类（error_kind 为空，如旧路径/未知构造）时退回原始 error_message，避免漂移。
        if failed and (terminal.error_kind or terminal.error_message):
            if terminal.error_kind:
                friendly = describe_error(
                    terminal.error_kind,
                    agent_info=agent_info,
                    detail=terminal.error_message,
                )
            else:
                friendly = terminal.error_message
            return self._completed_output(
                content=self._format_direct_result(
                    status="FAILED",
                    error_message=friendly,
                ),
                session_id=task_context.session_id,
                status=RunStatus.error,
                agent_info=agent_info,
                instruction=instruction,
                run_id=rewritten_run_id,
                metrics_payload=terminal.metrics,
            )
        return self._completed_output(
            content=self._format_payload_content(
                final_content=final_content,
                failed=failed,
            ),
            session_id=task_context.session_id,
            status=RunStatus.error if failed else RunStatus.completed,
            agent_info=agent_info,
            instruction=instruction,
            run_id=rewritten_run_id,
            metrics_payload=terminal.metrics,
        )

    def _format_payload_content(
        self,
        *,
        final_content: Any,
        failed: bool,
    ) -> str:
        if failed:
            return self._format_direct_result(
                status="FAILED",
                error_message=str(final_content or "执行失败"),
            )
        return self._format_direct_result(
            status="SUCCESS",
            payload=self._extract_payload(final_content),
        )

    @staticmethod
    def _format_direct_result(
        *,
        status: str,
        payload: dict[str, Any] | None = None,
        error_message: str | None = None,
    ) -> str:
        """将直连数字员工终态转换为用户可读文本。"""
        if status != "SUCCESS":
            return (
                f"任务执行失败：{error_message}"
                if error_message
                else "任务执行失败，请稍后重试。"
            )

        data = payload or {}
        if not data:
            return "任务已完成，但未产生有效输出。"
        if len(data) == 1:
            value = next(iter(data.values()))
            if isinstance(value, str):
                return value

        lines: list[str] = []
        for key, value in data.items():
            if isinstance(value, str):
                lines.append(f"{key}: {value}")
            elif isinstance(value, (dict, list)):
                lines.append(
                    f"{key}: {json.dumps(value, ensure_ascii=False, indent=2)}"
                )
            else:
                lines.append(f"{key}: {value}")
        return "\n".join(lines)

    def _completed_output(
        self,
        *,
        content: str,
        session_id: str | None,
        status: RunStatus,
        agent_info: AgentInfo,
        instruction: str,
        run_id: str | None = None,
        metrics_payload: dict | None = None,
    ) -> RunOutput:
        output = RunOutput(
            run_id=run_id or f"{DIRECT_PLAN_STEP_ID}:{uuid4().hex[:8]}",
            agent_id=self.id,
            agent_name=self.name,
            session_id=session_id,
            content=content,
            status=status,
        )
        # 把远程返回的 metrics 透传到 RunOutput.metrics，便于上层（task_tools / NodeResult）
        # 进一步利用而不需要再次解析 terminal state。
        if metrics_payload:
            output.metrics = self._build_run_metrics_from_payload(metrics_payload)
        return output

    @staticmethod
    def _build_run_metrics_from_payload(payload: dict) -> Any:
        """从 metrics_payload dict 构造一个 agno RunMetrics 对象（最小字段集合）。

        agno RunMetrics 包含了较多字段（含 details / additional_metrics 等），这里只
        填 token 计数和 details 列表，确保 RunOutput.metrics 在序列化时不丢精度。
        失败时返回 None，避免阻塞主流程。
        """
        try:
            from agno.metrics import ModelMetrics, RunMetrics
        except Exception:  # noqa: BLE001
            return None
        try:
            metrics = RunMetrics(
                input_tokens=int(payload.get("input_tokens", 0) or 0),
                output_tokens=int(payload.get("output_tokens", 0) or 0),
                total_tokens=int(payload.get("total_tokens", 0) or 0),
                cache_read_tokens=int(payload.get("cache_read_tokens", 0) or 0),
                cache_write_tokens=int(payload.get("cache_write_tokens", 0) or 0),
                reasoning_tokens=int(payload.get("reasoning_tokens", 0) or 0),
            )
            details = payload.get("details") or []
            if details:
                items: list[ModelMetrics] = []
                for item in details:
                    items.append(
                        ModelMetrics(
                            provider=item.get("provider", "") or "",
                            id=item.get("model_id", "") or "",
                            input_tokens=int(item.get("input_tokens", 0) or 0),
                            output_tokens=int(item.get("output_tokens", 0) or 0),
                            total_tokens=int(item.get("total_tokens", 0) or 0),
                            cache_read_tokens=int(item.get("cache_read_tokens", 0) or 0),
                            cache_write_tokens=int(item.get("cache_write_tokens", 0) or 0),
                            reasoning_tokens=int(item.get("reasoning_tokens", 0) or 0),
                        )
                    )
                metrics.details = {"chat": items}
            return metrics
        except Exception:  # noqa: BLE001
            return None

    def _empty_run_output(self, session_id: str | None = None) -> RunOutput:
        return RunOutput(
            run_id=f"direct_{uuid4().hex[:8]}",
            agent_id=self.id,
            agent_name=self.name,
            session_id=session_id,
            content="",
            status=RunStatus.completed,
        )

    @staticmethod
    def _build_remote_hitl_review(event: RemoteAgentHITLRequestEvent) -> TaskHITLInfo:
        return build_remote_hitl_review(event)

    @staticmethod
    def _extract_payload(content: Any) -> dict[str, Any]:
        if isinstance(content, dict):
            return content
        if isinstance(content, BaseModel):
            return content.model_dump(mode="json")
        if isinstance(content, str) and content:
            try:
                parsed = json.loads(content)
                return parsed if isinstance(parsed, dict) else {"content": parsed}
            except (json.JSONDecodeError, ValueError):
                return {"content": content}
        return {}

    @staticmethod
    def _extract_text(input_value: Any) -> str:
        if isinstance(input_value, TaskContext):
            return "\n".join(part.text or str(part.uri or "") for part in input_value.inputs)
        if isinstance(input_value, str):
            return input_value
        return str(input_value or "")

    @classmethod
    def _to_task_context(cls, input_value: Any, session_id: str | None, user_id: str | None) -> TaskContext:
        if isinstance(input_value, TaskContext):
            return input_value
        if isinstance(input_value, BaseModel):
            return TaskContext.model_validate(input_value.model_dump(mode="json"))
        if isinstance(input_value, dict):
            return TaskContext.model_validate(input_value)
        return TaskContext(
            trace_id=f"trace_{uuid4().hex[:8]}",
            request_id=f"req_{uuid4().hex[:8]}",
            session_id=session_id,
            user_id=user_id,
            source="chat",
            inputs=[InputPart(type="text", text=cls._extract_text(input_value))],
            metadata={},
        )
