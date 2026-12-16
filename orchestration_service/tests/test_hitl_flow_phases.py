"""人工交互显式阶段的交付顺序、轮次交接及清理契约。"""

import asyncio
from contextlib import asynccontextmanager
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call

import httpx
import pytest
from agno.models.response import ToolExecution
from agno.run.agent import RunPausedEvent

from digital_worker.direct import DIRECT_PLAN_STEP_ID
from digital_worker.hitl import claim_scope, flow
from digital_worker.hitl.waiter import HitlWaitResult
from digital_worker.types import DigitalWorkerPauseSignal, DigitalWorkerTerminalState
from schema.agent_info import AgentInfo
from schema.task_events import RemoteAgentHITLRequestEvent, RemoteAgentHITLResumedEvent


@pytest.fixture
def execution(monkeypatch):
    """隔离外部依赖，记录持久化、控制租约、续跑和清理的实际顺序。"""
    effects = []
    snapshots = []
    agent = AgentInfo(
        agent_id="worker", name="员工", endpoint="https://remote/workflows/worker",
        version="1", visible_scope=["public"], need_auth=True,
    )
    signal = DigitalWorkerPauseSignal(
        remote_run_id="remote-run", executor_run_id="executor-run",
        accumulated_content="before", endpoint="https://remote",
        kind="workflow", remote_id="worker",
        runnable=SimpleNamespace(timeout=httpx.Timeout(17)),
        pause_event=RunPausedEvent(
            run_id="executor-run",
            tools=[ToolExecution(
                tool_call_id="ask", tool_name="ask", requires_user_input=True,
                user_input_schema=[],
            )],
        ),
    )

    async def persist(hitl_id, snapshot):
        snapshots.append(snapshot)
        effects.append(("persist", hitl_id))
        return True

    async def cleanup(hitl_id):
        effects.append(("cleanup", hitl_id))

    async def handoff(previous, current, workflow):
        effects.append(("handoff", previous, current))
        return "ok"

    async def waiting(**kwargs):
        effects.append(("wait", kwargs["hitl_id"]))
        yield HitlWaitResult(
            "resume", payload={"user_id": "responder", "user_inputs": []},
            signal_id="claim",
        )

    @asynccontextmanager
    async def lease(registry, hitl_id, signal_id, workflow):
        effects.append(("lease_started", hitl_id))
        try:
            yield
        finally:
            effects.append(("lease_stopped", hitl_id))

    async def continuing(**kwargs):
        assert kwargs["user_id"] == "responder"
        assert kwargs["is_workflow_cancelled"] is registry.is_workflow_cancelled
        effects.append(("continue", kwargs["paused_signal"].remote_run_id))
        yield DigitalWorkerTerminalState(
            status="completed", remote_run_id="remote-run", accumulated_content="after",
        )

    registry = SimpleNamespace(
        is_workflow_cancelled=AsyncMock(return_value=False),
        persist_pending=AsyncMock(side_effect=persist),
        cleanup_hitl=AsyncMock(side_effect=cleanup),
        settle_claim=AsyncMock(return_value="ok"),
        retire_unpublished_pending=AsyncMock(return_value="ok"),
        complete_claim_handoff=AsyncMock(side_effect=handoff),
    )
    monkeypatch.setattr(flow, "get_hitl_registry", lambda: registry)
    monkeypatch.setattr(flow, "get_cancel_registry", lambda: object())
    monkeypatch.setattr(flow, "read_hitl_max_wait_seconds", lambda: 60)
    monkeypatch.setattr(flow, "_wall_time", lambda: 100)
    monkeypatch.setattr(flow, "get_jwt_issuer", lambda: SimpleNamespace(
        acquire_signing_key=AsyncMock(return_value="signing-key"),
    ))
    auth = Mock(return_value="service-token")
    cancel = Mock()
    monkeypatch.setattr(flow, "_resolve_auth_token", auth)
    monkeypatch.setattr(flow, "schedule_remote_cancel", cancel)
    monkeypatch.setattr(flow, "wait_for_hitl_signal", waiting)
    monkeypatch.setattr(claim_scope, "maintain_claim_lease", lease)
    monkeypatch.setattr(flow, "stream_remote_continue", continuing)
    monkeypatch.setattr(
        "utils.holiday_calendar.calendar_advance", lambda now, duration: now + duration,
    )

    def open_stream(step_id="step"):
        """通过公共入口消费完整流程，不依赖内部阶段函数。"""
        return flow.handle_remote_hitl(
            step_id=step_id, agent_info=agent, paused_signal=signal,
            continue_session_id="session", user_id="initiator",
            parent_run_id="parent", workflow_run_id="workflow",
            session_state={"_workflow_run_id": "workflow"},
        )

    return SimpleNamespace(
        open_stream=open_stream, registry=registry, effects=effects,
        snapshots=snapshots, signal=signal, agent=agent, auth=auth, cancel=cancel,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("step_id", [DIRECT_PLAN_STEP_ID, "step"])
async def test_request_is_durable_before_delivery(execution, step_id):
    """交付请求前保存归属与截止时间，交付后才开始等待；提前关闭不清理。"""
    stream = execution.open_stream(step_id)
    try:
        request = await anext(stream)
        assert isinstance(request, RemoteAgentHITLRequestEvent)
        assert execution.effects == [("persist", request.hitl_id)]
        snapshot = execution.snapshots[0]
        assert snapshot.step_id == step_id
        assert snapshot.remote_run_id == "remote-run"
        assert snapshot.endpoint == "https://remote" and snapshot.kind == "workflow"
        assert snapshot.deadline_at == 160
    finally:
        await stream.aclose()
    execution.registry.cleanup_hitl.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [False, OSError("unavailable")])
async def test_persistence_failure_does_not_publish_request(execution, failure):
    """持久化失败只交付错误终态，不等待、续跑或清理不存在的请求。"""
    execution.registry.persist_pending.side_effect = failure if failure else None
    execution.registry.persist_pending.return_value = False
    items = [item async for item in execution.open_stream()]
    assert len(items) == 1 and items[0].status == "error"
    assert execution.effects == []
    execution.registry.cleanup_hitl.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["cancel", "timeout", "pending_missing"])
async def test_wait_termination_cancels_and_cleans_before_terminal(
    execution, monkeypatch, kind,
):
    """等待终结先鉴权通知及清理，再交付取消终态。"""
    async def waiting(**kwargs):
        yield HitlWaitResult(kind, reason="stopped")

    monkeypatch.setattr(flow, "wait_for_hitl_signal", waiting)
    stream = execution.open_stream()
    try:
        request = await anext(stream)
        terminal = await anext(stream)
        assert terminal.status == "cancelled" and terminal.error_message == "stopped"
        assert execution.effects[-1] == ("cleanup", request.hitl_id)
        execution.auth.assert_called_once_with(execution.agent, "signing-key")
        execution.cancel.assert_called_once_with(
            runnable=execution.signal.runnable, remote_run_id="remote-run",
            auth_token="service-token", session_id="session",
        )
    finally:
        await stream.aclose()


@pytest.mark.asyncio
async def test_wait_termination_auth_failure_skips_cancel_but_cleans(
    execution, monkeypatch,
):
    """取消通知鉴权失败只记录，本地清理与取消终态照常完成。"""
    async def waiting(**kwargs):
        yield HitlWaitResult("cancel", reason="stopped")

    monkeypatch.setattr(flow, "wait_for_hitl_signal", waiting)
    monkeypatch.setattr(
        flow, "_resolve_auth_token",
        Mock(side_effect=ValueError("数字员工 worker 鉴权失败：无法生成访问令牌")),
    )
    stream = execution.open_stream()
    try:
        request = await anext(stream)
        terminal = await anext(stream)
        assert terminal.status == "cancelled" and terminal.error_message == "stopped"
        assert execution.effects[-1] == ("cleanup", request.hitl_id)
        execution.cancel.assert_not_called()
    finally:
        await stream.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("result", [None, HitlWaitResult("resume")])
async def test_missing_payload_preserves_pending(execution, monkeypatch, result):
    """没有有效响应载荷时返回错误，不冒充已正常处理的请求进行清理。"""
    async def waiting(**kwargs):
        if result is not None:
            yield result

    monkeypatch.setattr(flow, "wait_for_hitl_signal", waiting)
    items = [item async for item in execution.open_stream()]
    assert items[-1].status == "error"
    assert not any(isinstance(item, RemoteAgentHITLResumedEvent) for item in items)
    execution.registry.cleanup_hitl.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("handoff", ["ok", "invalid", "workflow_cancelled", "pending_missing"])
async def test_next_round_persists_before_handoff_and_lease_release(
    execution, monkeypatch, handoff,
):
    """新轮先持久化再交接，只有交接成功才结束旧租约并交付新请求。"""
    next_signal = deepcopy(execution.signal)

    async def continuing(**kwargs):
        yield next_signal

    monkeypatch.setattr(flow, "stream_remote_continue", continuing)
    if handoff != "ok":
        execution.registry.complete_claim_handoff.side_effect = None
        execution.registry.complete_claim_handoff.return_value = handoff
    stream = execution.open_stream()
    try:
        first = await anext(stream)
        assert isinstance(await anext(stream), RemoteAgentHITLResumedEvent)
        item = await anext(stream)
        second_id = execution.snapshots[1].hitl_id
        assert second_id != first.hitl_id
        execution.registry.complete_claim_handoff.assert_awaited_once_with(
            first.hitl_id, second_id, "workflow",
        )
        if handoff == "ok":
            assert isinstance(item, RemoteAgentHITLRequestEvent)
            assert execution.effects[-3:] == [
                ("persist", second_id), ("handoff", first.hitl_id, second_id),
                ("lease_stopped", first.hitl_id),
            ]
        else:
            assert item.status == ("error" if handoff == "invalid" else "cancelled")
            assert ("lease_stopped", first.hitl_id) not in execution.effects
        if handoff == "ok":
            execution.registry.cleanup_hitl.assert_not_awaited()
        else:
            assert ("cleanup", second_id) in execution.effects
    finally:
        await stream.aclose()
    assert execution.effects[-1] == ("lease_stopped", first.hitl_id)


@pytest.mark.asyncio
async def test_next_round_persistence_failure_settles_old_claim(execution, monkeypatch):
    """新轮持久化失败交付错误前结算旧领取，避免误报执行失联。"""
    next_signal = deepcopy(execution.signal)

    async def continuing(**kwargs):
        yield next_signal

    monkeypatch.setattr(flow, "stream_remote_continue", continuing)
    execution.registry.persist_pending.side_effect = [True, False]
    stream = execution.open_stream()
    try:
        request = await anext(stream)
        assert isinstance(await anext(stream), RemoteAgentHITLResumedEvent)
        assert (await anext(stream)).status == "error"
        assert execution.registry.persist_pending.await_count == 2
        execution.registry.complete_claim_handoff.assert_not_awaited()
        execution.registry.settle_claim.assert_awaited_once_with(
            request.hitl_id, "claim", "workflow",
        )
        execution.registry.cleanup_hitl.assert_awaited_once_with(request.hitl_id)
        assert ("lease_stopped", request.hitl_id) not in execution.effects
    finally:
        await stream.aclose()
    assert execution.effects[-1] == ("lease_stopped", request.hitl_id)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [RuntimeError, asyncio.CancelledError])
async def test_cleanup_failure_does_not_replace_result_or_swallow_cancellation(
    execution, failure,
):
    """普通清理失败不覆盖终态，任务取消仍继续传播并关闭租约。"""
    execution.registry.cleanup_hitl.side_effect = failure()
    stream = execution.open_stream()
    try:
        request = await anext(stream)
        assert isinstance(await anext(stream), RemoteAgentHITLResumedEvent)
        if failure is RuntimeError:
            assert (await anext(stream)).status == "completed"
        else:
            with pytest.raises(asyncio.CancelledError):
                await anext(stream)
    finally:
        await stream.aclose()
    assert execution.effects[-1] == ("lease_stopped", request.hitl_id)


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["completed", "empty", "error", "closed", "cancelled"])
async def test_continue_exit_preserves_cleanup_ownership(execution, monkeypatch, outcome):
    """正常及普通异常均结算；关闭和任务取消保留失联兜底依据。"""
    terminal = DigitalWorkerTerminalState(status="completed", accumulated_content="after")

    async def continuing(**kwargs):
        try:
            yield SimpleNamespace(event="RunContent", content="delta")
            if outcome == "error":
                raise ValueError("continue failed")
            if outcome == "cancelled":
                raise asyncio.CancelledError()
            if outcome == "completed":
                yield terminal
        finally:
            execution.effects.append(("source_closed",))

    monkeypatch.setattr(flow, "stream_remote_continue", continuing)
    stream = execution.open_stream()
    try:
        request = await anext(stream)
        assert isinstance(await anext(stream), RemoteAgentHITLResumedEvent)
        assert (await anext(stream)).content == "delta"
        if outcome == "closed":
            await stream.aclose()
        elif outcome in {"error", "cancelled"}:
            with pytest.raises(ValueError if outcome == "error" else asyncio.CancelledError):
                await anext(stream)
        else:
            result = await anext(stream)
            assert result.status == "completed"
            if outcome == "completed":
                assert result is terminal
            else:
                assert result.accumulated_content == "before"
            assert execution.effects[-2:] == [
                ("source_closed",), ("cleanup", request.hitl_id),
            ]
    finally:
        await stream.aclose()
    if outcome == "error":
        execution.registry.settle_claim.assert_awaited_once_with(
            request.hitl_id, "claim", "workflow",
        )
        execution.registry.cleanup_hitl.assert_awaited_once_with(request.hitl_id)
    if outcome in {"closed", "cancelled"}:
        execution.registry.settle_claim.assert_not_awaited()
        execution.registry.cleanup_hitl.assert_not_awaited()
    assert execution.effects[-1] == ("lease_stopped", request.hitl_id)


@pytest.mark.asyncio
@pytest.mark.parametrize("step_id", [DIRECT_PLAN_STEP_ID, "step"])
async def test_payload_failure_settles_before_stopping_lease(
    execution, monkeypatch, step_id,
):
    """领取后用户载荷处理失败也结算，不能留下尚未启动心跳的旧 claim。"""
    monkeypatch.setattr(
        flow, "apply_user_payload_to_hitl_target",
        Mock(side_effect=ValueError("invalid user payload")),
    )
    stream = execution.open_stream(step_id)
    try:
        request = await anext(stream)
        with pytest.raises(ValueError, match="invalid user payload"):
            await anext(stream)
        execution.registry.settle_claim.assert_awaited_once_with(
            request.hitl_id, "claim", "workflow",
        )
        assert execution.effects[-3:] == [
            ("lease_started", request.hitl_id),
            ("cleanup", request.hitl_id),
            ("lease_stopped", request.hitl_id),
        ]
    finally:
        await stream.aclose()


@pytest.mark.asyncio
async def test_new_pending_is_cleaned_when_handoff_raises(execution, monkeypatch):
    """交接命令抛出普通异常时，未发布的新等待和旧领取都必须收口。"""
    next_signal = deepcopy(execution.signal)

    async def continuing(**kwargs):
        yield next_signal

    monkeypatch.setattr(flow, "stream_remote_continue", continuing)
    execution.registry.complete_claim_handoff.side_effect = OSError("handoff failed")
    stream = execution.open_stream()
    try:
        first = await anext(stream)
        await anext(stream)
        with pytest.raises(OSError, match="handoff failed"):
            await anext(stream)
        second_id = execution.snapshots[1].hitl_id
        assert execution.registry.cleanup_hitl.await_args_list == [
            call(second_id), call(first.hitl_id),
        ]
    finally:
        await stream.aclose()
