"""远程流的首次建立与共享消费：续接、交付、暂停、终态与关闭。

运行事件的计费、追踪及评估由固定观察者响应；本模块只发布观察点，
不读取这些功能的状态。HITL 等待与业务候选选择仍由上层用例负责。
"""

from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack, aclosing
from dataclasses import dataclass, field
from inspect import isawaitable
from time import monotonic, perf_counter
from sys import exception
from typing import Any, AsyncIterator, Awaitable, Callable, Literal

import httpx
from agno.agent import RemoteAgent
from agno.exceptions import RemoteServerUnavailableError, RunCancelledException
from agno.run.agent import RunEvent
from agno.run.cancel import araise_if_cancelled
from agno.run.team import TeamRunEvent
from agno.team import RemoteTeam
from agno.utils.log import log_warning
from agno.workflow import RemoteWorkflow

from digital_worker.cancel import schedule_remote_cancel
from digital_worker.capabilities import (
    is_external_adapter_remote as _is_external_adapter_remote,
    remote_agno_version_supports_background as _remote_agno_version_supports_background,
    remote_entity_has_db as _remote_entity_has_db,
)
from digital_worker.completion_delivery import assess_completion_content
from digital_worker.diagnostics import RemoteStreamDiagnostics
from digital_worker.events import (
    RUN_CONTENT_EVENTS,
    as_run_id,
    enrich_intermediate_content_identity,
    extract_remote_error_text,
    is_paused_event,
    normalize_remote_event,
    normalize_run_content_for_forward,
    resolve_executor_run_id_for_workflow_hitl,
    resolve_remote_run_id_for_event,
    resolve_target_event_names,
    runnable_endpoint,
    runnable_entity_id,
    runnable_kind,
)
from digital_worker.ids import rewrite_run_id
from digital_worker.jwt_token_issuer import get_jwt_issuer
from extensions.worker_runtime import open_execution, worker_context
from digital_worker.recovery import classify_terminal_state
from digital_worker.request_context import (
    filter_remote_arun_kwargs as _filter_remote_arun_kwargs,
    remote_session_state as _remote_session_state,
    resolve_auth_token as _resolve_auth_token,
)
from digital_worker.stream_observers import StreamExit, StreamObserver, StreamObservers
from digital_worker.transport import (
    RemoteStreamResumeState as _RemoteStreamResumeState,
    build_resume_stream as _build_resume_stream,
    with_background_fallback as _with_background_fallback,
    with_resume_reconnect,
)
from digital_worker.types import DigitalWorkerPauseSignal, DigitalWorkerTerminalState
from extensions.contracts import OriginalOutputIdentity
from schema.agent_info import AgentInfo
from utils.cancel_registry import get_cancel_registry
from utils.workflow_cancellation import cancel_local_workflow
from schema.remote_events import mark_remote_forwarded


@dataclass(frozen=True, kw_only=True)
class StreamingContext:
    """本轮流交互需要的身份、鉴权和取消关联，不持有观测或业务计划状态。"""

    step_id: str
    agent_info: AgentInfo
    runnable: Any
    auth_token_provider: Callable[[], str | None]
    is_workflow_cancelled: Callable[[str], Awaitable[bool]]
    run_session_id: str | None = None
    parent_run_id: str | None = None
    workflow_run_id: str | None = None


class _CrossProcessCancelled(Exception):
    """远端流所属工作流已在其他进程取消。"""


@dataclass
class _StreamState:
    """一次流消费的游标、内容、运行身份和取消登记。"""

    context: StreamingContext
    remote_run_id: str = ""
    accumulated_content: str = ""
    # 本轮开始前已交付的正文（HITL 续跑带入）；完成稿比较用它构造真实交付基线。
    initial_accumulated_content: str = ""
    overwrite_accumulated_on_complete: bool = False
    content_may_exceed_streamed: bool = False
    last_event_index: int = -1
    event_index_seen: bool = False
    # 本轮真实经流式通道交付的正文。完成稿比较只认这份“已流出”基线，不能用
    # 可能已被完成稿覆盖过的累计值冒充。
    streamed_content_for_completion: str = ""
    streamed_team_content_by_run_id: dict[str, str] = field(default_factory=dict)
    registered_run_ids: set[str] = field(default_factory=set)
    last_cross_cancel_check_at: float = 0.0
    last_event: Any = None
    last_event_name: str = ""
    started_at: float = field(default_factory=perf_counter)
    cancel_registry: Any = field(default_factory=lambda: get_cancel_registry())

    def advance_cursor(self, raw_event: Any) -> Any:
        """推进权威索引；旧版本回放不能回退游标，无索引事件不能越过权威边界。"""
        if isinstance(raw_event, tuple) and len(raw_event) == 2:
            resumed_index, raw_event = raw_event
            if isinstance(resumed_index, int):
                self.last_event_index = max(self.last_event_index, resumed_index)
                self.event_index_seen = True
        else:
            event_index = getattr(raw_event, "event_index", None)
            if isinstance(event_index, int):
                self.last_event_index = event_index
                self.event_index_seen = True
            elif not self.event_index_seen:
                self.last_event_index += 1
        return raw_event

    async def register(self, run_id: str) -> None:
        """本轮只登记一次外层远端运行，避免重复触发启动前取消检查。"""
        if self.context.parent_run_id and run_id and run_id not in self.registered_run_ids:
            self.registered_run_ids.add(run_id)
            await self.cancel_registry.register_child(self.context.parent_run_id, run_id)

    async def unregister(self) -> None:
        """释放本轮持有的父子运行关联。"""
        for run_id in self.registered_run_ids:
            await self.cancel_registry.unregister_child(self.context.parent_run_id, run_id)
        self.registered_run_ids.clear()

    async def check_cancelled(self) -> None:
        """在读取边界响应本地取消，跨进程 Redis 检查按时间节流。"""
        if self.context.parent_run_id:
            await araise_if_cancelled(self.context.parent_run_id)
        if self.context.workflow_run_id:
            now = monotonic()
            if now - self.last_cross_cancel_check_at >= 0.5:
                self.last_cross_cancel_check_at = now
                if await self.context.is_workflow_cancelled(self.context.workflow_run_id):
                    await cancel_local_workflow(
                        self.context.workflow_run_id,
                        parent_run_id=self.context.parent_run_id,
                    )
                    raise _CrossProcessCancelled(
                        f"workflow {self.context.workflow_run_id} cancelled (cross-process)"
                    )

    async def prepare_event(
        self, raw_event: Any, *, on_remote_run_id: Any = None,
    ) -> tuple[Any, str, str | None, Any, OriginalOutputIdentity]:
        """解析原始运行身份后改写展示身份，并在任何观察和交付前摘除远端会话状态。

        原始身份必须在 enrich/rewrite **之前**冻结：展示重写后的 run_id 不能反推
        成扩展的归属证据。可信远端 run_id 一解析出来就立即通知扩展，此时还没有展示改写。
        """
        event, event_name = normalize_remote_event(raw_event)
        # 扩展只认原始 (run_id, agent_id)，必须在展示改写前冻结。
        original_identity = OriginalOutputIdentity.from_event(event)
        original_run_id = as_run_id(getattr(event, "run_id", None))
        resolved_id = resolve_remote_run_id_for_event(
            event=event, event_name=event_name, runnable=self.context.runnable,
            current_remote_run_id=self.remote_run_id,
        )
        if resolved_id and resolved_id != self.remote_run_id:
            self.remote_run_id = resolved_id
            await self.register(resolved_id)
            if on_remote_run_id is not None:
                # 回调失败只影响记账，无权打断事件透传（fail-open）。
                try:
                    await on_remote_run_id(resolved_id)
                except Exception as exc:  # noqa: BLE001
                    log_warning(
                        f"远端 run 标识回调失败 step_id={self.context.step_id}: "
                        f"{type(exc).__name__}: {exc}"
                    )
        enrich_intermediate_content_identity(
            event, agent_id=self.context.agent_info.agent_id,
            agent_name=self.context.agent_info.name, remote_run_id=self.remote_run_id,
        )
        remote_session_state = getattr(event, "session_state", None)
        if remote_session_state is not None:
            event.session_state = None
        return event, event_name, original_run_id, remote_session_state, original_identity

    def accumulate_content(
        self, event: Any, event_name: str, original_run_id: str | None,
        target_completed_event: str,
    ) -> None:
        """交付后累计内容；完成稿比较与累计覆盖策略彼此独立。

        - 流式增量永远计入 ``accumulated_content``（首跑交付口径）与
          ``streamed_content_for_completion``（真实已流出基线）；
        - 完成事件一律评估 ``content_may_exceed_streamed``（首跑同样需要，否则
          完成稿独有/修订正文不会进入主 Agent 的工具文本）；
        - 只有 ``overwrite_accumulated_on_complete``（续跑通道）才用完成稿覆盖累计，
          且显式空串同样覆盖——``None`` 才表示“无快照”。
        """
        if event_name in RUN_CONTENT_EVENTS:
            delta = getattr(event, "content", None)
            if isinstance(delta, str) and delta:
                if event_name == RunEvent.run_content.value:
                    self.accumulated_content += delta
                    self.streamed_content_for_completion += delta
                else:
                    leader_key = original_run_id or ""
                    self.streamed_team_content_by_run_id[leader_key] = (
                        self.streamed_team_content_by_run_id.get(leader_key, "") + delta
                    )
        elif event_name == target_completed_event:
            content = getattr(event, "content", None)
            if target_completed_event == TeamRunEvent.run_completed.value:
                leader_content = self.streamed_team_content_by_run_id.get(
                    original_run_id or "", "",
                )
                assessment = assess_completion_content(
                    content, streamed=leader_content, accumulated=leader_content,
                    normalize=normalize_run_content_for_forward,
                )
            else:
                # 已实际交付的正文基线：暂停前已交付的 initial + 本轮真实流式增量。
                delivered_baseline = (
                    self.initial_accumulated_content + self.streamed_content_for_completion
                )
                assessment = assess_completion_content(
                    content,
                    streamed=self.streamed_content_for_completion,
                    accumulated=delivered_baseline,
                    normalize=normalize_run_content_for_forward,
                )
            if assessment is not None:
                self.content_may_exceed_streamed = assessment.may_exceed_streamed
                if self.overwrite_accumulated_on_complete:
                    self.accumulated_content = assessment.text

    def pause_signal(
        self, event: Any, event_name: str, original_run_id: str | None,
    ) -> DigitalWorkerPauseSignal:
        """生成暂停事实；外层运行标识与 Workflow 内部 executor 标识分别保存。"""
        return DigitalWorkerPauseSignal(
            remote_run_id=self.remote_run_id, pause_event=event,
            accumulated_content=self.accumulated_content, runnable=self.context.runnable,
            executor_run_id=resolve_executor_run_id_for_workflow_hitl(
                event=event, event_name=event_name, runnable=self.context.runnable,
                original_run_id=original_run_id,
            ),
            endpoint=runnable_endpoint(self.context.runnable),
            kind=runnable_kind(self.context.runnable),
            remote_id=runnable_entity_id(self.context.runnable),
        )

    def terminal(
        self, status: str, error_message: str | None = None,
    ) -> DigitalWorkerTerminalState:
        """构造执行终态；用量载荷留给观察者填充。"""
        terminal = DigitalWorkerTerminalState(
            status=status, last_event=self.last_event if status in {"completed", "error"} else None,
            last_event_name=self.last_event_name if status in {"completed", "error"} else "",
            accumulated_content=self.accumulated_content,
            remote_run_id=self.remote_run_id,
            latency_ms=int((perf_counter() - self.started_at) * 1000),
            error_message=error_message,
            content_may_exceed_streamed=self.content_may_exceed_streamed,
        )
        kind = classify_terminal_state(terminal)
        if kind is not None:
            terminal.error_kind = kind.value
        return terminal


async def _finish_stream(
    state: _StreamState, observers: StreamObserver, outcome: StreamExit,
) -> None:
    """发布退出观察点并释放关联；暂停保留关联供后续取消，其他路径释放。

    不将退出简单统一成一个 finally：历史异常/关闭在注销前结束 span，
    正常终态则先注销，再结束观测；这些先后关系由退出契约测试固定。
    """
    if outcome.reason in {"exception", "closed", "paused"}:
        observers.on_stopped(outcome)
        if outcome.reason != "paused":
            await state.unregister()
    else:
        await state.unregister()
        observers.on_stopped(outcome)


async def iter_streaming_events(
    stream: AsyncIterator[Any],
    *,
    context: StreamingContext,
    observers: StreamObserver,
    initial_remote_run_id: str = "",
    initial_accumulated_content: str = "",
    overwrite_accumulated_on_complete: bool = False,
    stream_resume_state: _RemoteStreamResumeState | None = None,
) -> AsyncIterator[Any]:
    """驱动已建立的远程流，产出适配事件、暂停信号或唯一终态。

    本函数取得 stream 的关闭责任；重连只续接同一运行，不重启远端任务。
    交付前发布观测点，交付后再累计内容及发布已交付观察点；调用方提前关闭
    不会执行尚未恢复的 yield 后逻辑。观察者不决定取消、暂停或终态。

    ``observers`` 是唯一钩子：加工、观察、尾部释放和收尾都经它转发。本函数一旦
    开始执行，就是该钩子本轮收尾的唯一所有者，每个退出路径只调用一次 ``finish``。
    """
    state = _StreamState(
        context, remote_run_id=initial_remote_run_id,
        accumulated_content=initial_accumulated_content,
        initial_accumulated_content=initial_accumulated_content,
        overwrite_accumulated_on_complete=overwrite_accumulated_on_complete,
    )
    completed_event, error_event = resolve_target_event_names(context.runnable)
    diagnostics = RemoteStreamDiagnostics(
        context=lambda: {
            "agent_id": context.agent_info.agent_id,
            "endpoint": runnable_endpoint(context.runnable),
            "session_id": context.run_session_id,
            "workflow_run_id": context.workflow_run_id,
            "parent_run_id": context.parent_run_id, "step_id": context.step_id,
            "remote_run_id": state.remote_run_id,
            "background": bool(
                stream_resume_state and stream_resume_state.background_active
            ),
            "background_reason": (
                stream_resume_state.background_reason if stream_resume_state
                else "continue_not_supported" if initial_remote_run_id else "not_enabled"
            ),
        },
        phase="continue" if initial_remote_run_id else "run",
    )
    diagnostics.emit("stream_opened")

    def reconnect() -> AsyncIterator[Any]:
        """断线时读取最新运行标识、游标和服务令牌。"""
        return _build_resume_stream(
            runnable=context.runnable, remote_run_id=state.remote_run_id,
            last_event_index=state.last_event_index, session_id=context.run_session_id,
            auth_token=context.auth_token_provider(),
        )

    async def _tail(outcome: StreamExit) -> tuple[Any, ...]:
        """收口钩子并取回尾部；尾部沿用普通事件类型与归属。"""
        events = await observers.finish(outcome)
        for event in events:
            _prepare_delivery(event)
        return events

    def _prepare_delivery(event):
        """所有出口在加工结束后统一补展示身份，展开的新事件也只改写一次。"""
        rewrite_run_id(
            event, context.step_id, context.workflow_run_id or context.parent_run_id,
        )
        mark_remote_forwarded(event)

    async def _deliver_released(events: tuple[Any, ...]) -> AsyncIterator[Any]:
        """安全尾部沿与普通增量相同的观察／交付／累计路径。"""
        for released in events:
            event_name = released.event
            original_id = released._extension_original_run_id
            observers.on_event(
                released, event_name, state.remote_run_id, None,
                paused=False,
            )
            yield released
            state.accumulate_content(
                released, event_name, original_id, completed_event,
            )
            observers.on_delivered(released, event_name)

    reason = "error"
    exit_event = None
    error_message = None
    pause_delivered = False
    try:
        async with AsyncExitStack() as streams:
            if hasattr(stream, "aclose"):
                streams.push_async_callback(stream.aclose)
            await state.register(initial_remote_run_id)
            remote_stream = await streams.enter_async_context(aclosing(with_resume_reconnect(
                stream, resume_state=stream_resume_state,
                reconnect_factory=reconnect, can_reconnect=lambda: bool(state.remote_run_id),
                # /resume 若从更小的索引回放，说明远端忽略了本地 floor（旧版数据库
                # 回放会重排索引），由传输层按不可续接处理并重抛原始错误。
                last_received_index=lambda: state.last_event_index,
                diagnostics=diagnostics,
            )))
            async for raw_event in remote_stream:
                raw_event = state.advance_cursor(raw_event)
                await state.check_cancelled()
                event, event_name, original_id, remote_session_state, original_identity = (
                    await state.prepare_event(
                        raw_event, on_remote_run_id=observers.on_remote_run_id,
                    )
                )
                paused = is_paused_event(event, event_name, context.runnable)
                # 正文保护必须在观察、交付与累计之前完成：这些出口消费同一份事件。
                processed = await observers.process(event, event_name, original_identity)
                for event in processed:
                    _prepare_delivery(event)
                    delivery_name = getattr(event, "event", event_name)
                    delivery_paused = paused and delivery_name == event_name
                    observers.on_event(
                        event, delivery_name, state.remote_run_id, remote_session_state,
                        paused=delivery_paused,
                    )
                    remote_session_state = None
                    if delivery_paused:
                        signal = state.pause_signal(event, event_name, original_id)
                        paused_exit = StreamExit("paused", state.remote_run_id)
                        await _finish_stream(state, observers, paused_exit)
                        async for released in _deliver_released(await _tail(paused_exit)):
                            yield released
                        signal.accumulated_content = state.accumulated_content
                        signal.resume_state = observers.resume_state
                        pause_delivered = True
                        yield signal
                        return
                    if delivery_name in RUN_CONTENT_EVENTS:
                        if (
                            getattr(event, "content", "") == ""
                            and getattr(event, "reasoning_content", "") == ""
                        ):
                            continue
                        event.content = normalize_run_content_for_forward(event.content)
                    yield event
                    state.accumulate_content(
                        event, delivery_name, original_id, completed_event,
                    )
                    if delivery_name in {completed_event, error_event}:
                        state.last_event, state.last_event_name = event, delivery_name
                    observers.on_delivered(event, delivery_name)
    except (GeneratorExit, asyncio.CancelledError) as exc:
        # 暂停已交付：关联与钩子收尾都已在暂停分支完成，关闭时不再释放——
        # HITL 等待期间的取消仍需按父子关系找到这个远端 run（与退出契约一致）。
        if not pause_delivered:
            closed = StreamExit("closed", state.remote_run_id, event=exc)
            await _finish_stream(state, observers, closed)
            # 关闭阶段不再 yield；GeneratorExit 不套用中断收尾，交给尝试作用域关闭。
            await observers.finish(closed)
        raise
    except (_CrossProcessCancelled, RunCancelledException) as exc:
        reason = "cross_cancel" if isinstance(exc, _CrossProcessCancelled) else "cancelled"
        exit_event = None if reason == "cross_cancel" else exc
        error_message = str(exc)
        schedule_remote_cancel(
            runnable=context.runnable, remote_run_id=state.remote_run_id,
            auth_token=context.auth_token_provider(), session_id=context.run_session_id,
        )
    except Exception as exc:
        if isinstance(exc, RemoteServerUnavailableError) and isinstance(
            exc.original_error, httpx.ReadTimeout,
        ):
            reason, exit_event, error_message = "timeout", exc, str(exc)
        else:
            # 断流/异常也是真实终态的一种：先把可交付的安全尾部排空再上抛，
            # 与旧执行链的交付口径一致（不把业务正文永久扣在保护器里）。
            failed = StreamExit("exception", state.remote_run_id, event=exc)
            try:
                async for released in _deliver_released(await _tail(failed)):
                    yield released
            except (GeneratorExit, asyncio.CancelledError):
                # 尾部交付期间被关闭/取消：钩子已按原异常收口，只需释放取消关联。
                await _finish_stream(
                    state, observers, StreamExit("closed", state.remote_run_id))
                raise
            except BaseException:
                await _finish_stream(
                    state, observers, StreamExit("exception", state.remote_run_id, event=exc),
                )
                raise
            await _finish_stream(
                state, observers, StreamExit("exception", state.remote_run_id, event=exc),
            )
            raise
    else:
        reason = "completed" if state.last_event_name == completed_event else "error"
        exit_event = state.last_event
        if reason == "error":
            error_message = extract_remote_error_text(state.last_event)
            diagnostics.emit(
                "remote_run_error" if state.last_event else "stream_ended_without_terminal",
                remote_error=error_message,
            )

    # 真实终态：先有序排空安全尾部并累计，再构造并交付 terminal。
    # 尾部与 terminal 之间的工作都发生在最后一次交付之前：消费者若恰在尾部关闭，
    # 仍须释放关联并收口钩子，不能留下悬挂登记。
    terminal_delivered = False
    try:
        terminal = state.terminal(
            "cancelled" if reason == "cross_cancel" else reason, error_message,
        )
        outcome = StreamExit(reason, state.remote_run_id, exit_event, terminal)
        final_events = await _tail(outcome)
        async for released in _deliver_released(final_events):
            yield released
        if final_events:
            terminal.accumulated_content = state.accumulated_content
        observers.settle_output(terminal)
        await _finish_stream(state, observers, outcome)
        terminal_delivered = True
        yield terminal
    except BaseException:
        if not terminal_delivered:
            closed = StreamExit("closed", state.remote_run_id)
            await _finish_stream(state, observers, closed)
            # 钩子已收口时 finish 不重放，未收口时按中断补齐。
            await observers.finish(closed)
        raise


async def _background_enabled(
    agent_info: AgentInfo, runnable: Any, auth_token: str | None,
    *, resume_state: _RemoteStreamResumeState,
) -> bool:
    """仅对确认支持后台执行和事件缓冲的标准远端实体开启续接。"""
    from configuration import get_active_config

    if not get_active_config().digital_worker_enable_background:
        reason = "disabled_by_config"
    elif agent_info.worker_type == "skills":
        reason = "skill_worker"
    elif isinstance(runnable, RemoteWorkflow):
        reason = "remote_workflow"
    elif not await _remote_agno_version_supports_background(runnable, auth_token=auth_token):
        reason = "version_unsupported_or_unknown"
    elif not await _remote_entity_has_db(runnable, auth_token=auth_token):
        reason = "database_missing_or_unknown"
    else:
        external = await _is_external_adapter_remote(runnable, auth_token=auth_token)
        reason = (
            "supported" if external is False
            else "external_adapter_or_sandbox" if external is True
            else "entity_unknown"
        )
    resume_state.background_reason = reason
    return reason == "supported"


async def stream_remote_run(
    *,
    step_id: str,
    agent_info: AgentInfo,
    instruction: str,
    runnable: Any,
    run_session_id: str | None,
    user_id: str | None,
    is_workflow_cancelled: Callable[[str], Awaitable[bool]],
    session_state: dict[str, Any] | None = None,
    parent_run_id: str | None = None,
    workflow_run_id: str | None = None,
    entry: Literal["direct", "orchestration"] | None = None,
    followup_step: bool = False,
    worker_call: Any | None = None,
    trusted_workflow_run_id: str | None = None,
    **kwargs: Any,
) -> AsyncIterator[Any]:
    """运行远程数字员工并透传事件。

    员工扩展在 background 能力探测完成后才做发送前准备，避免“这次要发什么”与
    “这次真的发出什么”之间隔一次无关出网。扩展加工链的流收尾由
    ``iter_streaming_events`` 经钩子完成，本函数只结发送账并发布扩展通知。

    Args:
        entry: 调用点确认的入口（直连或编排）；未知时为 ``None``。
        followup_step: 本次是否为系统合成的追加步骤。
        worker_call: 同一逻辑调用跨恢复尝试持有的通用处理器作用域。
        trusted_workflow_run_id: 本轮可信 root；空串表示缺少可信归属。
    """

    # 先异步获取会话密钥，再同步签发首次请求的用户令牌；取消和重连按需签发服务令牌。
    _signing_key = await get_jwt_issuer().acquire_signing_key(agent_info)
    auth_token = _resolve_auth_token(agent_info, _signing_key, user_id)

    resume_state = _RemoteStreamResumeState()
    resume_state.background_active = await _background_enabled(
        agent_info, runnable, auth_token, resume_state=resume_state,
    )

    # 只把框架远端类型交给扩展；其他可运行对象统一按 custom 处理。
    integration = await open_execution(worker_context(
        session_state=session_state,
        agent_info=agent_info,
        step_id=step_id,
        instruction=instruction,
        workflow_run_id=trusted_workflow_run_id or "",
        entry=entry,
        followup_step=followup_step,
        target_kind=(
            runnable_kind(runnable)
            if isinstance(runnable, (RemoteAgent, RemoteTeam, RemoteWorkflow)) else "custom"
        ),
        session_id=run_session_id, user_id=user_id,
    ), owner=worker_call)

    context = StreamingContext(
        step_id=step_id, agent_info=agent_info, runnable=runnable,
        auth_token_provider=lambda: _resolve_auth_token(agent_info, _signing_key),
        is_workflow_cancelled=is_workflow_cancelled,
        run_session_id=run_session_id, parent_run_id=parent_run_id,
        workflow_run_id=workflow_run_id,
    )
    # 实际发送文本用可变容器承载：降级重发与 trace 都读取“这次真正发什么”，
    # 不能在首次请求构造时永久绑定旧 collection 的指引。
    send_text = {"value": integration.instruction}

    async def _trace_text() -> str:
        """trace 输入副本：遮蔽本次追加的自报指引，不改实际发送文本。"""
        return await integration.mask_trace_input(send_text["value"])

    # 扩展已完成发送准备；此后任何失败都要走到同一段收尾。消费器未接管时，
    # ``integration.close`` 会按中断补齐处理器收尾。
    try:
        observers = StreamObservers(
            agent_info=agent_info, step_id=step_id, session_state=session_state,
            workflow_run_id=workflow_run_id or parent_run_id,
            run_session_id=run_session_id, user_id=user_id,
            instruction=await _trace_text(), extension=integration,
        )
        arun_kwargs = _filter_remote_arun_kwargs(kwargs)
        arun_kwargs.update(
            session_id=run_session_id, user_id=user_id,
            session_state=_remote_session_state(
                session_state, workflow_run_id=workflow_run_id, step_id=step_id,
            ),
            stream=True, stream_events=True, auth_token=auth_token,
        )
        arun_kwargs.pop("background", None)

        def _open_stream(with_background: bool) -> Any:
            """按当前实际发送文本发起请求；降级工厂在钩子完成后才被调用。"""
            options = dict(arun_kwargs)
            if with_background:
                options["background"] = True
            integration.send_started = True
            return runnable.arun(send_text["value"], **options)

        async def _before_fallback() -> None:
            """background 明确拒绝后先切换发送身份与文本，再运行降级工厂。"""
            await integration.on_background_fallback()
            send_text["value"] = integration.instruction
            observers.set_instruction(await _trace_text())

        if resume_state.background_active:
            remote_stream = _with_background_fallback(
                lambda: _open_stream(True),
                lambda: _open_stream(False),
                resume_state, label=f"arun agent={agent_info.agent_id}",
                before_fallback=_before_fallback,
            )
        else:
            remote_stream = _open_stream(False)
        if isawaitable(remote_stream):
            remote_stream = await remote_stream
        async with aclosing(iter_streaming_events(
            remote_stream, context=context, observers=observers,
            stream_resume_state=resume_state,
        )) as stream:
            async for item in stream:
                # 扩展的本地通知先于对应事件交付。
                for notification in integration.take_events():
                    yield notification
                yield item
    except BaseException as exc:
        # 消费器未收口时按中断补齐（已收口则不重放），先于发送账结算；
        # 生成器关闭不按中断处理，交给 ``integration.close``。
        if not isinstance(exc, GeneratorExit):
            await integration.afinalize_interrupted(exc)
        # 发送账收尾只读异常类型，不改变异常本身。GeneratorExit 期间不能再 yield，
        # 否则会抛 RuntimeError 盖掉真正原因；事实已落库，补报执行器会送达。
        pending = await integration.finish("exception", exc=exc)
        if not isinstance(exc, GeneratorExit):
            for memory_event in pending:
                yield memory_event
        raise
    else:
        for memory_event in await integration.finish("completed"):
            yield memory_event
    finally:
        await integration.close(exception())
