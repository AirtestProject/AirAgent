"""远程 HITL 发布、持久化与多轮续跑用例。"""

from __future__ import annotations

from contextlib import aclosing
from time import time as _wall_time
from typing import Any, AsyncIterator
from uuid import uuid4

from agno.utils.log import log_info, log_warning
from agno.workflow.types import StepRequirement

from digital_worker.cancel import (
    schedule_remote_cancel,
    schedule_remote_cancel_from_snapshot,
)
from digital_worker.hitl.continuation import stream_remote_continue
from digital_worker.hitl.claim_scope import HitlClaimScope, manage_hitl_claim
from digital_worker.hitl.payloads import (
    extract_all_unanswered_hitl_payload,
    extract_hitl_schemas,
)
from digital_worker.hitl.presentation import extract_hitl_trigger_info
from digital_worker.hitl.requirements import (
    extract_hitl_target,
    is_external_execution_required,
    is_requires_user_input_hitl,
)
from digital_worker.hitl.responses import apply_user_payload_to_hitl_target
from digital_worker.hitl.waiter import HitlWaitResult, wait_for_hitl_signal
from digital_worker.request_context import resolve_auth_token as _resolve_auth_token
from digital_worker.types import (
    DigitalWorkerPauseSignal,
    DigitalWorkerTerminalState,
)
from schema.agent_info import AgentInfo
from schema.task_events import RemoteAgentHITLRequestEvent, RemoteAgentHITLResumedEvent
from utils.cancel_registry import get_cancel_registry
from digital_worker.hitl.config import read_hitl_max_wait_seconds
from digital_worker.hitl.registry import (
    HitlRegistry,
    HitlStoreUnavailable,
    get_hitl_registry,
)
from digital_worker.hitl.signal_protocol import EndReason, SIGNAL_STATE_WAITING
from digital_worker.jwt_token_issuer import SigningKey, get_jwt_issuer
from utils.cancel_user_context import get_cancel_source
from utils.workflow_cancellation import cancel_local_workflow


async def cancel_pending_hitl(
    workflow_run_id: str, reason: str = "",
) -> list[str]:
    """投递工作流下的 HITL 取消并通知远端，返回首次入队的标识；不清理 pending。"""
    if not workflow_run_id:
        return []
    registry = get_hitl_registry()
    end_reason = {
        "user_cancelled": EndReason.USER_CANCELLED,
        "cancelled": EndReason.CANCELLED,
        "hitl_timeout": EndReason.HITL_TIMEOUT,
        "owner_lost": EndReason.OWNER_LOST,
    }.get(get_cancel_source(), EndReason.WORKFLOW_CANCELLED)
    cancelled_ids: list[str] = []
    marked = False
    try:
        marked = await registry.mark_workflow_cancelled(
            workflow_run_id, end_reason=end_reason.value,
        )
        resolve_reason = getattr(registry, "workflow_cancel_end_reason", None)
        if marked and resolve_reason is not None:
            preserved = await resolve_reason(workflow_run_id)
            if preserved is not None:
                end_reason = EndReason(preserved)
    except Exception as exc:
        log_warning(
            f"HITL cancel 标记失败 workflow_run_id={workflow_run_id}: {exc}"
        )
    try:
        for hitl_id in await registry.list_pending_by_workflow(workflow_run_id):
            try:
                snapshot = await registry.load_pending(hitl_id)
            except HitlStoreUnavailable as exc:
                # 单条快照不可读不应阻断其余 HITL 的取消投递；远端通知降级为跳过。
                log_warning(f"HITL cancel 读取快照失败 hitl_id={hitl_id}: {exc}")
                snapshot = None
            result = await registry.enqueue_hitl_signal(
                hitl_id,
                signal_type="cancel",
                reason=reason or f"workflow run {workflow_run_id} cancelled",
                end_reason=end_reason.value,
            )
            if result == "ok":
                cancelled_ids.append(hitl_id)
            if snapshot is not None:
                await schedule_remote_cancel_from_snapshot(snapshot)
    except Exception as exc:
        log_warning(
            f"HITL cancel 投递失败 workflow_run_id={workflow_run_id}: {exc}"
        )
    if cancelled_ids:
        log_info(
            f"HITL cancel workflow_run_id={workflow_run_id} "
            f"cancelled={cancelled_ids} reason={reason}"
        )
    return cancelled_ids


async def handle_remote_hitl(
    *,
    step_id: str,
    agent_info: AgentInfo,
    paused_signal: DigitalWorkerPauseSignal,
    continue_session_id: str | None,
    user_id: str | None,
    parent_run_id: str | None = None,
    workflow_run_id: str | None = None,
    trusted_workflow_run_id: str | None = None,
    session_state: dict[str, Any] | None = None,
) -> AsyncIterator[Any]:
    """托管完整人工交互链，跨轮保持领取租约，退出时关闭全部后台任务。"""
    async with manage_hitl_claim(
        get_hitl_registry(), workflow_run_id or parent_run_id,
    ) as claim_scope:
        async with aclosing(_handle_remote_hitl(
            step_id=step_id, agent_info=agent_info, paused_signal=paused_signal,
            continue_session_id=continue_session_id, user_id=user_id,
            parent_run_id=parent_run_id, workflow_run_id=workflow_run_id,
            trusted_workflow_run_id=trusted_workflow_run_id,
            session_state=session_state,
            claim_scope=claim_scope,
        )) as stream:
            async for item in stream:
                if isinstance(item, DigitalWorkerTerminalState):
                    await claim_scope.finish()
                yield item


async def _handle_remote_hitl(
    *,
    step_id: str,
    agent_info: AgentInfo,
    paused_signal: DigitalWorkerPauseSignal,
    continue_session_id: str | None,
    user_id: str | None,
    claim_scope: HitlClaimScope,
    parent_run_id: str | None = None,
    workflow_run_id: str | None = None,
    trusted_workflow_run_id: str | None = None,
    session_state: dict[str, Any] | None = None,
) -> AsyncIterator[Any]:
    """处理远程数字员工 HITL 暂停与恢复（Redis signal 快路径）。

    direct 与 orchestrated 两种调用方式统一使用 Redis pending hash 的
    ``signal_state`` 作为等待原语：持有执行协程的 pod 以短命令轮询观察状态，任意
    pod 收到 resume/cancel/timeout 后原子更新状态并保留 mailbox。等待期间 workflow
    始终保持 ``running``，不升级 paused，也不进入数字员工的 ``acontinue_run`` 续跑路径。

    参数:
        workflow_run_id: 顶层工作流 run_id，用于把 pending snapshot 与
            ``OrchestrationWorkflow.acancel_run`` / ``cancel_pending_hitl``
            关联。父工作流被取消时通过 Redis 取消标记与 cancel signal 让等待中的
            owner 在下一轮轮询退出。
            当未提供时回退使用 ``parent_run_id`` 作为关联键。
    """
    registry = get_hitl_registry()
    cancel_registry = get_cancel_registry()
    max_wait_seconds = read_hitl_max_wait_seconds()
    current_signal = paused_signal
    # 会话级签名密钥：HITL 恢复期间的 cancel/timeout 分支需同步签发 JWT，密钥在此
    # await 取得（命中 ContextVar 缓存近乎免费），cancel 分支同步签发不带
    # ``sub`` 的服务令牌。
    _signing_key = await get_jwt_issuer().acquire_signing_key(agent_info)
    # 注册到 HitlRegistry 时优先使用顶层工作流 run_id；当调用方未透传时
    # 回退到 parent_run_id（通常是上一级 agent run_id），便于上层取消逻辑
    # 即使未升级也能命中本条目。
    registry_workflow_run_id = workflow_run_id or parent_run_id
    previous_hitl_id: str | None = None

    while True:
        hitl_id = f"hitl_{uuid4().hex}"
        hitl_target = extract_hitl_target(current_signal.pause_event)
        if hitl_target is None:
            yield DigitalWorkerTerminalState(
                status="error",
                accumulated_content=current_signal.accumulated_content,
                remote_run_id=current_signal.remote_run_id,
                error_message="远程暂停事件缺少 ToolExecution 信息",
            )
            return

        request_fields = _build_hitl_request_fields(current_signal.pause_event, hitl_target)
        deadline_at = await _persist_pending_hitl(
            registry=registry, hitl_id=hitl_id, step_id=step_id,
            agent_info=agent_info, paused_signal=current_signal,
            continue_session_id=continue_session_id, user_id=user_id,
            parent_run_id=parent_run_id, workflow_run_id=workflow_run_id,
            max_wait_seconds=max_wait_seconds,
        )
        if deadline_at is None:
            # Redis 不可用：无法跨 pod 投递 signal，不能进入轮询。直接返回 error，
            # 不 yield request 事件，避免前端对不可恢复的 HITL 发起 resume。
            yield DigitalWorkerTerminalState(
                status="error",
                accumulated_content=current_signal.accumulated_content,
                remote_run_id=current_signal.remote_run_id,
                error_message="HITL Redis 快路径不可用，无法等待用户响应",
            )
            return

        if previous_hitl_id is not None:
            try:
                handoff = await registry.complete_claim_handoff(
                    previous_hitl_id, hitl_id, registry_workflow_run_id,
                )
            except Exception:
                await _discard_unpublished_hitl(
                    registry, hitl_id, registry_workflow_run_id,
                )
                raise
            if handoff != "ok":
                await _discard_unpublished_hitl(
                    registry, hitl_id, registry_workflow_run_id,
                )
                terminal = DigitalWorkerTerminalState(
                    status="error" if handoff == "invalid" else "cancelled",
                    remote_run_id=current_signal.remote_run_id,
                    accumulated_content=current_signal.accumulated_content,
                    error_message="HITL 轮次交接未生效",
                )
                yield terminal
                return
            await claim_scope.handed_off()
            previous_hitl_id = None

        request_event = RemoteAgentHITLRequestEvent(
            run_id=parent_run_id,
            hitl_id=hitl_id,
            step_id=step_id,
            agent_id=getattr(current_signal.pause_event, "agent_id", "") or agent_info.agent_id,
            agent_name=getattr(current_signal.pause_event, "agent_name", "") or agent_info.name,
            content=getattr(current_signal.pause_event, "content", "") or "",
            remote_run_id=current_signal.remote_run_id,
            requires_user_input=is_requires_user_input_hitl(current_signal.pause_event),
            **request_fields,
        )
        yield request_event
        result = None
        async with aclosing(wait_for_hitl_signal(
            registry=registry, cancel_registry=cancel_registry, hitl_id=hitl_id,
            parent_run_id=parent_run_id, workflow_run_id=registry_workflow_run_id,
            deadline_at=deadline_at,
        )) as waiting_stream:
            async for waiting in waiting_stream:
                if isinstance(waiting, HitlWaitResult):
                    result = waiting
                else:
                    yield waiting
        if result is not None and result.kind != "resume":
            await cancel_local_workflow(
                registry_workflow_run_id, parent_run_id=parent_run_id,
                reason=result.reason, source=result.end_reason,
            )
            yield await _cancel_waiting_hitl(
                registry=registry, hitl_id=hitl_id, paused_signal=current_signal,
                result=result, agent_info=agent_info, signing_key=_signing_key,
                continue_session_id=continue_session_id,
            )
            return

        if result is not None:
            await claim_scope.start(hitl_id, result.signal_id)
        user_payload = result.payload if result is not None else None
        if user_payload is None:
            yield DigitalWorkerTerminalState(
                status="error",
                accumulated_content=current_signal.accumulated_content,
                remote_run_id=current_signal.remote_run_id,
                error_message="HITL 等待异常结束：未收到用户 payload",
            )
            # 异常结束未 claim：保留 snapshot，不清理
            return

        response_user_id = user_payload.get("user_id", user_id)
        apply_user_payload_to_hitl_target(hitl_target, user_payload)

        # 把用户响应一并放入事件，方便前端回显已提交内容；
        # user_payload 由 /api/hitl/resume 端点写入 HitlRegistry，结构与
        # _HitlResumeBody 完全一致，这里直接透传即可。
        next_signal: DigitalWorkerPauseSignal | None = None
        terminal_state: DigitalWorkerTerminalState | None = None
        yield RemoteAgentHITLResumedEvent(
            run_id=parent_run_id, hitl_id=hitl_id, step_id=step_id,
            user_inputs=user_payload.get("user_inputs"),
            user_selections=user_payload.get("user_selections"),
            confirmations=user_payload.get("confirmations"),
            output_reviews=user_payload.get("output_reviews"),
        )
        async with aclosing(stream_remote_continue(
            step_id=step_id,
            agent_info=agent_info,
            paused_signal=current_signal,
            updated_tool=hitl_target,
            continue_session_id=continue_session_id,
            user_id=response_user_id,
            parent_run_id=parent_run_id,
            workflow_run_id=registry_workflow_run_id,
            # 记忆归属只认首跑冻结的可信 root，不随 registry 回退规则变化。
            trusted_workflow_run_id=trusted_workflow_run_id,
            session_state=session_state,
            is_workflow_cancelled=registry.is_workflow_cancelled,
        )) as stream:
            async for item in stream:
                if isinstance(item, DigitalWorkerPauseSignal):
                    next_signal = item
                    break
                if isinstance(item, DigitalWorkerTerminalState):
                    terminal_state = item
                    continue
                yield item

        if next_signal is not None:
            previous_hitl_id = hitl_id
            current_signal = next_signal
            continue
        if terminal_state is not None:
            yield terminal_state
            return
        yield DigitalWorkerTerminalState(
            status="completed",
            accumulated_content=current_signal.accumulated_content,
            remote_run_id=current_signal.remote_run_id,
        )
        return


def _build_hitl_request_fields(pause_event: Any, hitl_target: Any) -> dict[str, Any]:
    """投影暂停事件的待响应表单与触发来源，返回请求事件的展示字段。"""
    payload = extract_all_unanswered_hitl_payload(pause_event)
    # Workflow 只返回最小步骤要求时，仍从本次续跑目标提取兼容表单。
    if (
        payload.user_input_schema is None
        and payload.user_feedback_schema is None
        and payload.confirmation_requests is None
        and payload.output_review_requests is None
    ):
        payload.user_input_schema, payload.user_feedback_schema = extract_hitl_schemas(hitl_target)
    external_execution = is_external_execution_required(hitl_target)
    hitl_trigger = "step" if isinstance(hitl_target, StepRequirement) else "tool"
    tools, steps = extract_hitl_trigger_info(pause_event)
    return {
        "user_input_schema": payload.user_input_schema,
        "user_feedback_schema": payload.user_feedback_schema,
        "confirmation_requests": payload.confirmation_requests,
        "output_review_requests": payload.output_review_requests,
        "external_execution": external_execution,
        "hitl_trigger": hitl_trigger,
        "tools": tools,
        "steps": steps,
    }


async def _persist_pending_hitl(
    *,
    registry: HitlRegistry,
    hitl_id: str,
    step_id: str,
    agent_info: AgentInfo,
    paused_signal: DigitalWorkerPauseSignal,
    continue_session_id: str | None,
    user_id: str | None,
    parent_run_id: str | None,
    workflow_run_id: str | None,
    max_wait_seconds: int,
) -> float | None:
    """计算工作日截止时间并持久化本轮快照；成功返回截止时间，失败返回 None。

    工作流和父运行关联沿用原取消协议；快照只写 signal 快路径与取消通知实际读取的
    控制字段。日历仅使用进程内的本地配置，不改变原等待窗口的计算规则。
    """
    from utils.holiday_calendar import calendar_advance

    deadline_at = calendar_advance(_wall_time(), max_wait_seconds)
    registry_workflow_run_id = workflow_run_id or parent_run_id
    if not registry_workflow_run_id:
        return None
    try:
        from digital_worker.hitl.snapshot import HitlSnapshot

        snapshot = HitlSnapshot(
            hitl_id=hitl_id,
            workflow_run_id=registry_workflow_run_id,
            session_id=continue_session_id or "",
            user_id=user_id,
            agent_id=agent_info.agent_id or "",
            kind=(paused_signal.kind or "agent"),
            endpoint=paused_signal.endpoint or str(agent_info.endpoint or ""),
            remote_id=paused_signal.remote_id or agent_info.agent_id or "",
            remote_run_id=paused_signal.remote_run_id or "",
            step_id=step_id or "",
            continue_session_id=continue_session_id,
            max_wait_seconds=max_wait_seconds,
            signal_state=SIGNAL_STATE_WAITING,
            signal_id="",
            deadline_at=deadline_at,
        )
        if await registry.persist_pending(hitl_id, snapshot):
            return deadline_at
        log_warning(
            f"HITL snapshot 未持久化 hitl_id={hitl_id}，Redis 快路径不可用，返回 error"
        )
    except Exception as exc:  # noqa: BLE001
        log_warning(
            "HITL persist_pending 失败 hitl_id=%s: %s",
            hitl_id,
            exc,
        )
    return None


async def _cancel_waiting_hitl(
    *,
    registry: HitlRegistry,
    hitl_id: str,
    paused_signal: DigitalWorkerPauseSignal,
    result: HitlWaitResult,
    agent_info: AgentInfo,
    signing_key: SigningKey | None,
    continue_session_id: str | None,
) -> DigitalWorkerTerminalState:
    """按等待结果通知远端并收尾，返回取消终态。

    取消通知失败只记录日志：鉴权或调度异常都不阻断本地清理和取消终态。
    """
    try:
        schedule_remote_cancel(
            runnable=paused_signal.runnable,
            remote_run_id=paused_signal.remote_run_id,
            auth_token=_resolve_auth_token(agent_info, signing_key),
            session_id=continue_session_id,
        )
    except Exception as exc:  # noqa: BLE001 —— 取消通知失败只记录，不阻断本地收尾
        log_warning(f"HITL cancel 远端通知失败 hitl_id={hitl_id}: {exc}")
    await _cleanup_finished_hitl(registry, hitl_id)
    return DigitalWorkerTerminalState(
        status="cancelled",
        accumulated_content=paused_signal.accumulated_content,
        remote_run_id=paused_signal.remote_run_id,
        error_message=result.reason,
    )


async def _cleanup_finished_hitl(registry: HitlRegistry, hitl_id: str) -> None:
    """尽力清理已处理请求，必须在交付终态前完成；异常退出不调用本阶段。"""
    try:
        await registry.cleanup_hitl(hitl_id)
    except Exception:  # noqa: BLE001
        pass


async def _discard_unpublished_hitl(
    registry: HitlRegistry, hitl_id: str, workflow_run_id: str,
) -> None:
    """先记录未发布请求已经撤销，防止删除失败后误作有效等待超时。"""
    result = await registry.retire_unpublished_pending(hitl_id, workflow_run_id)
    if result not in {"ok", "missing", "cancelled"}:
        raise HitlStoreUnavailable(f"HITL 未发布请求撤销未确认: {result}")
    await _cleanup_finished_hitl(registry, hitl_id)
