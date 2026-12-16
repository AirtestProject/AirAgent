"""HITL 续跑的请求装配、响应人作用域与受控重试。"""

from __future__ import annotations

from contextlib import aclosing
from inspect import isawaitable
from sys import exception
from typing import Any, AsyncIterator, Awaitable, Callable

from agno.models.response import ToolExecution
from agno.run.requirement import RunRequirement
from agno.workflow import RemoteWorkflow
from agno.workflow.types import StepRequirement

from digital_worker.hitl.requirements import (
    build_executor_step_requirement as _build_executor_step_requirement,
)
from digital_worker.events import runnable_kind
from digital_worker.jwt_token_issuer import get_jwt_issuer
from digital_worker.recovery import ErrorKind, with_recovery
from digital_worker.request_context import (
    reset_x_user_id,
    resolve_auth_token as _resolve_auth_token,
    set_x_user_id,
)
from digital_worker.stream_observers import StreamObservers
from digital_worker.streaming import StreamingContext, iter_streaming_events
from digital_worker.types import DigitalWorkerPauseSignal, DigitalWorkerTerminalState
from extensions.worker_runtime import WorkerCall, open_execution, worker_context
from schema.agent_info import AgentInfo


def _continue_kwargs(
    paused_signal: DigitalWorkerPauseSignal,
    updated_tool: ToolExecution | RunRequirement | StepRequirement,
    *, session_id: str | None, auth_token: str | None,
    step_id: str, workflow_run_id: str | None,
) -> dict[str, Any]:
    """按 agno 3 的 Agent/Team 与 Workflow 契约构造续跑参数，不传响应人或 background。"""
    kwargs: dict[str, Any] = {
        "run_id": paused_signal.remote_run_id, "stream": True, "stream_events": True,
        "session_id": session_id, "auth_token": auth_token,
    }
    if isinstance(paused_signal.runnable, RemoteWorkflow):
        kwargs["step_requirements"] = [
            updated_tool if isinstance(updated_tool, StepRequirement)
            else _build_executor_step_requirement(
                updated_tool, paused_signal,
                step_id=step_id, workflow_run_id=workflow_run_id,
            )
        ]
    else:
        kwargs["requirements"] = [
            updated_tool if isinstance(updated_tool, RunRequirement)
            else RunRequirement(updated_tool)
        ]
    return kwargs


async def stream_remote_continue(
    *,
    step_id: str,
    agent_info: AgentInfo,
    paused_signal: DigitalWorkerPauseSignal,
    updated_tool: ToolExecution | RunRequirement | StepRequirement,
    continue_session_id: str | None,
    user_id: str | None,
    is_workflow_cancelled: Callable[[str], Awaitable[bool]],
    parent_run_id: str | None = None,
    workflow_run_id: str | None = None,
    trusted_workflow_run_id: str | None = None,
    session_state: dict[str, Any] | None = None,
) -> AsyncIterator[Any]:
    """继续执行已暂停的远程数字员工。

    续跑请求本身按 ``recovery`` 的受控策略重试：只在尚未交付事件、且错误属于连接
    建立失败 / 连接超时 / 429 时重试——此时请求没有送达远端，远端 run 仍是 paused，
    重试不会重复执行。事件已交付后的断线不重试、也不 ``/resume``：continue 的事件
    在 agno 2.x 上不进入远端事件流（帧上没有 ``event_index``），本地无法安全对齐，
    断线仍按原错误语义上抛，由调用方把本轮标记为失败。

    每次尝试重建观察者与续跑正文保护器：失败尝试已在退出观察点收尾本轮 span /
    用量，复用会把下一轮观测记到已收尾的对象上；保护器也必须只持有本轮保护状态。

    Args:
        workflow_run_id: HITL registry / 事件 / 取消关联使用的运行 ID（可能回退
            parent_run_id），保持原关联语义。
        trusted_workflow_run_id: 首跑冻结的可信记忆 root，只用于续跑保护器与
            collection 收口。缺失时不猜归属，直接无保护继续。

    记忆接线（design D1/D2/D3）：保护器按可信 root + 原远端运行身份读取唯一冻结
    tag/refs；保护后的安全正文作为累计初值交给共享消费器，候选尾部留在保护器内。
    原 collection 的收口只发生在共享消费器给出真实远端终态之后，且至多一次。
    """
    if agent_info.worker_type == "skills":
        from sandbox.availability import get_skill_worker_availability

        availability = get_skill_worker_availability()
        if not availability.enabled:
            yield DigitalWorkerTerminalState(
                status="error", error_kind=ErrorKind.UNAVAILABLE.value,
                remote_run_id=paused_signal.remote_run_id,
                error_message=f"DIGITAL_WORKER_UNAVAILABLE: {availability.reason}",
            )
            return
    runnable = paused_signal.runnable

    _signing_key = await get_jwt_issuer().acquire_signing_key(agent_info)
    kwargs = _continue_kwargs(
        paused_signal, updated_tool, session_id=continue_session_id,
        auth_token=_resolve_auth_token(agent_info, _signing_key),
        step_id=step_id, workflow_run_id=workflow_run_id,
    )
    context = StreamingContext(
        step_id=step_id, agent_info=agent_info, runnable=runnable,
        auth_token_provider=lambda: _resolve_auth_token(agent_info, _signing_key),
        is_workflow_cancelled=is_workflow_cancelled,
        run_session_id=continue_session_id, parent_run_id=parent_run_id,
        workflow_run_id=workflow_run_id,
    )

    worker_call = WorkerCall()
    pending_notifications = []

    async def _attempt() -> AsyncIterator[Any]:
        """一次续跑尝试：重建观察者、保护器与远端请求，重试不共享观测状态。"""
        # 每个 attempt 都新建扩展尝试，不复用首跑尝试（可能已暂停或已收尾）；
        # 缺少可信 root 时扩展按无归属处理，不拿 registry/parent 关联键猜归属。
        extension_context = worker_context(
            instruction="", agent_info=agent_info, session_state=session_state,
            step_id=step_id, workflow_run_id=trusted_workflow_run_id or "",
            target_kind=runnable_kind(runnable) or "custom",
            remote_run_id=paused_signal.remote_run_id, continuation=True,
            session_id=continue_session_id, user_id=user_id,
        )
        integration = await open_execution(
            extension_context, owner=worker_call,
            delivered_text=paused_signal.accumulated_content,
            resume_state=paused_signal.resume_state,
        )
        attempt_error = None
        try:
            observers = StreamObservers(
                agent_info=agent_info, step_id=step_id, session_state=session_state,
                workflow_run_id=workflow_run_id or parent_run_id,
                run_session_id=continue_session_id, user_id=user_id, extension=integration,
            )
            # 保护后的安全正文作为累计初值；候选尾部只归本轮扩展处理器，避免被消费器
            # 当作普通初值重复外发。未装配扩展时保持原有累计初值语义。
            initial_content = integration.initial_accumulated_content
            # 响应人只在构造远端请求头时可见，不写入 user_id 表单或污染后续协程。
            token = set_x_user_id(user_id)
            try:
                integration.send_started = True
                remote_stream = runnable.acontinue_run(**kwargs)
                if isawaitable(remote_stream):
                    remote_stream = await remote_stream
            finally:
                reset_x_user_id(token)
            async with aclosing(iter_streaming_events(
                remote_stream, context=context, observers=observers,
                initial_accumulated_content=initial_content,
                initial_remote_run_id=paused_signal.remote_run_id,
                # 续跑场景下，远程可能直接给出最终内容而不走 RunContent 增量；
                # 用完成事件中的内容覆盖累计值，与原 ``stream_remote_continue`` 行为一致。
                overwrite_accumulated_on_complete=True,
                # stream_resume_state 不传：continue 不重连，断线按原错误语义上抛。
            )) as stream:
                async for item in stream:
                    pending_notifications.extend(integration.take_events())
                    yield item
        except BaseException as exc:
            attempt_error = exc
            # 消费器未收口时按中断补齐（已收口则不重放），先于发送账结算；
            # 生成器关闭不按中断处理，交给尝试作用域关闭。
            if not isinstance(exc, GeneratorExit):
                await integration.afinalize_interrupted(exc)
            raise
        finally:
            try:
                pending_notifications.extend(await integration.finish(
                    "exception" if attempt_error else "completed", exc=attempt_error,
                ))
            finally:
                await integration.close(attempt_error)

    try:
        async with aclosing(with_recovery(_attempt, parent_run_id=parent_run_id)) as stream:
            async for item in stream:
                notifications, pending_notifications[:] = tuple(pending_notifications), []
                for notification in notifications:
                    yield notification
                yield item
    except BaseException as error:
        if not isinstance(error, GeneratorExit):
            for notification in pending_notifications:
                yield notification
        raise
    else:
        for notification in pending_notifications:
            yield notification
    finally:
        await worker_call.close(exception())
