# coding=utf-8
"""验证直连数字员工 HITL 超时取消后 ``_adapt_plan_events`` 的状态上报一致性。

覆盖场景：直连数字员工 HITL 超时 → reaper 触发 acancel_run → 远程返回 cancelled
终态 → ``_run_direct_stream`` 产出 ``PlanStepCompletedEvent(status="cancelled")`` →
``_adapt_plan_events`` 流末兜底第二次 sync 应：
1. agents 中该 agent 状态为 ``cancelled``（而非 ``error``）；
2. 携带 ``reason="hitl timeout"``（从 cancel_registry 跨协程读取）。
"""

from __future__ import annotations

from typing import Any

import pytest
from agno.run.cancel import acancel_run as agno_acancel_run
from agno.run.cancel import acleanup_run, aregister_run

from schema.task_events import (
    PlanStepCompletedEvent,
    PlanStepStartedEvent,
)
from utils.cancel_registry import (
    get_cancel_registry,
    reset_cancel_registry_for_testing,
)


@pytest.fixture(autouse=True)
def _reset_registries():
    """每个用例独立的 cancel_registry 单例。"""
    reset_cancel_registry_for_testing()
    yield
    reset_cancel_registry_for_testing()


async def _drive_adapt_plan_events(
    proxy: Any,
    workflow_run_id: str,
    fake_stream: Any,
) -> list[tuple[Any, str | None, str, Any]]:
    """驱动 ``_adapt_plan_events`` 并捕获所有 sync_task_activity 调用。

    返回 ``[(session_id, override_status, reason, tracker), ...]``。
    """
    sync_calls: list[tuple[Any, str | None, str, Any]] = []

    import agents.digital_worker_proxy_agent as proxy_mod

    original_sync = proxy_mod.sync_task_activity

    def _capture(session_id, tracker, *, override_status=None, review=None, reason=""):
        sync_calls.append((session_id, override_status, reason, tracker))

    proxy_mod.sync_task_activity = _capture
    try:
        async for _ in proxy._adapt_plan_events(
            fake_stream,
            session_id="sess-direct",
            workflow_run_id=workflow_run_id,
            collect_scope=None,
        ):
            pass
    finally:
        proxy_mod.sync_task_activity = original_sync
    return sync_calls


@pytest.mark.asyncio
async def test_run_direct_stream_maps_cancelled_run_status_to_cancelled_event() -> None:
    """``_run_direct_stream`` 把 RunStatus.cancelled 映射为 step 级 cancelled。

    构造 ``_stream_remote_direct`` 返回 cancelled RunOutput，断言产出的
    PlanStepCompletedEvent.status == "cancelled"（而非 "failed"）。
    """
    from agno.run.agent import RunOutput
    from agno.run.base import RunStatus

    from agents.digital_worker_proxy_agent import DigitalWorkerProxyAgent
    from digital_worker.direct import DIRECT_PLAN_STEP_ID
    from schema.agent_info import AgentInfo, AgentProto
    from schema.task import TaskContext, InputPart
    from schema.task_events import PlanStepCompletedEvent

    agent_info = AgentInfo(
        agent_id="remote-agent",
        name="remote-agent",
        description="远程数字员工",
        version="1.0.0",
        proto=AgentProto.AGNO,
        endpoint="https://example.com/api/agents/remote-agent",
        visible_scope=["public"],
    )
    task_context = TaskContext(
        trace_id="trace_1",
        request_id="req_1",
        session_id="sess_1",
        user_id="proj_user@example.com",
        inputs=[InputPart(type="text", text="执行任务")],
    )

    proxy = DigitalWorkerProxyAgent.__new__(DigitalWorkerProxyAgent)

    async def _fake_remote_stream(**_kwargs):
        # _stream_remote_direct 的职责是把 DigitalWorkerTerminalState 转成
        # RunOutput；这里直接 yield cancelled RunOutput，模拟
        # _build_direct_terminal_output 在 terminal.status="cancelled" 下的产出。
        yield RunOutput(
            run_id="direct-step:cancelled",
            agent_id="remote-agent",
            agent_name="remote-agent",
            session_id="sess_1",
            content="执行已取消",
            status=RunStatus.cancelled,
        )

    # 替换 _stream_remote_direct，绕过真实远程调用
    proxy._stream_remote_direct = _fake_remote_stream  # type: ignore[assignment]

    outputs: list[Any] = []
    async for ev in proxy._run_direct_stream(
        agent_info=agent_info,
        instruction="执行任务",
        task_context=task_context,
        session_state={},
        stream_events=True,
        yield_run_output=False,
    ):
        outputs.append(ev)

    completed_events = [
        e for e in outputs if isinstance(e, PlanStepCompletedEvent)
    ]
    assert completed_events, "应产出 PlanStepCompletedEvent"
    assert completed_events[-1].status == "cancelled", (
        f"RunStatus.cancelled 应映射为 step 级 cancelled，实际: {completed_events[-1].status}"
    )
    assert completed_events[-1].step_id == DIRECT_PLAN_STEP_ID


@pytest.mark.asyncio
async def test_second_sync_carries_reason_and_cancelled_agent() -> None:
    """直连 HITL 超时取消后，流末兜底 sync 应携带 reason + agent cancelled 状态。

    模拟 ``_run_direct_stream`` 在 RunStatus.cancelled 下产出
    PlanStepCompletedEvent(status="cancelled")，前置 mark_cancelled 写入 reason，
    断言流末兜底（第二次 sync）的 tracker 中该 step 为 cancelled、reason 一致。
    """
    from agents.digital_worker_proxy_agent import DigitalWorkerProxyAgent

    workflow_run_id = "wf-direct-hitl-timeout"
    await aregister_run(workflow_run_id)

    proxy = DigitalWorkerProxyAgent.__new__(DigitalWorkerProxyAgent)
    proxy._activity_trackers_by_session = {}

    async def _fake_stream():
        # 直连步骤开始
        yield PlanStepStartedEvent(
            run_id=workflow_run_id,
            plan_id="direct-plan",
            step_id="direct-step",
        )
        # 模拟 reaper 触发取消：acancel_run 标记 cancellation manager
        await agno_acancel_run(workflow_run_id)
        # acancel_run 内会 mark_cancelled，这里直接用 agno 取消故手动写入
        await get_cancel_registry().mark_cancelled(
            workflow_run_id, "hitl timeout"
        )
        # _run_direct_stream 把 RunStatus.cancelled 映射为此事件
        yield PlanStepCompletedEvent(
            run_id=workflow_run_id,
            plan_id="direct-plan",
            step_id="direct-step",
            status="cancelled",
        )

    sync_calls = await _drive_adapt_plan_events(proxy, workflow_run_id, _fake_stream())

    try:
        # 流末兜底是最后一次 sync，override_status=cancelled
        assert sync_calls, "应至少有一次 sync"
        last = sync_calls[-1]
        assert last[1] == "cancelled", f"最后一次 sync 应为 cancelled，实际: {last[1]}"
        # 携带 reason（跨协程从 cancel_registry 读取）
        assert last[2] == "hitl timeout", (
            f"流末 cancelled sync 应携带 reason=hitl timeout，实际: {last[2]}"
        )
        # tracker 中该 step 状态为 cancelled（而非 error）
        tracker = last[3]
        detail = tracker.build_status_detail()
        assert detail.agents, "tracker 应包含 agent 记录"
        cancelled_agents = [a for a in detail.agents if a.status == "cancelled"]
        assert cancelled_agents, (
            f"应有 status=cancelled 的 agent，实际 agents: {detail.agents}"
        )
    finally:
        await acleanup_run(workflow_run_id)


@pytest.mark.asyncio
async def test_second_sync_without_mark_cancelled_has_empty_reason() -> None:
    """用户主动 /cancel 路径未写 reason 时，流末 sync reason 为空（非报错）。"""
    from agents.digital_worker_proxy_agent import DigitalWorkerProxyAgent

    workflow_run_id = "wf-direct-user-cancel"
    await aregister_run(workflow_run_id)

    proxy = DigitalWorkerProxyAgent.__new__(DigitalWorkerProxyAgent)
    proxy._activity_trackers_by_session = {}

    async def _fake_stream():
        yield PlanStepStartedEvent(
            run_id=workflow_run_id,
            plan_id="direct-plan",
            step_id="direct-step",
        )
        await agno_acancel_run(workflow_run_id)
        # 不 mark_cancelled：模拟用户主动 /cancel 未绑定 reason
        yield PlanStepCompletedEvent(
            run_id=workflow_run_id,
            plan_id="direct-plan",
            step_id="direct-step",
            status="cancelled",
        )

    sync_calls = await _drive_adapt_plan_events(proxy, workflow_run_id, _fake_stream())

    try:
        last = sync_calls[-1]
        assert last[1] == "cancelled"
        assert last[2] == "", (
            f"未写 reason 时流末 sync reason 应为空串，实际: {last[2]}"
        )
    finally:
        await acleanup_run(workflow_run_id)
