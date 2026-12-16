# coding=utf-8
"""数字员工 HITL Redis signal 快路径 ``handle_remote_hitl`` 生命周期测试。

覆盖 Task 2.x 与 3.x：
- direct / orchestrated 统一走 Redis 状态轮询（断言不保存进程内等待状态）。
- 先持久化 pending 再 yield RemoteAgentHITLRequestEvent。
- 轮询到 resume signal → claim → apply payload → stream_remote_continue → completed，并清理。
- cancel signal 唤醒 owner → 远程 cancel + cancelled 终态 + 清理。
- timeout（本地 deadline 到达）→ cancelled 终态 + 清理。
- 陈旧 signal（被 cancel 覆盖）claim 失败 → 丢弃并继续轮询。
- 嵌套 HITL：第二次 resume 不消费第一次残留 signal。
- 异常退出（CancelledError）保留 snapshot，不清理。
"""

from __future__ import annotations
import digital_worker.hitl.flow as dw_hitl_flow
import digital_worker.hitl.waiter as dw_hitl_waiter

import asyncio
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from digital_worker.hitl.snapshot import HitlSnapshot


# --------------------------------------------------------------------
# _FakeRedis：模拟 signal 协议（eval/hset/hget 等）
# --------------------------------------------------------------------


from hitl_signal_testkit import FakeRedis as _FakeRedis


# --------------------------------------------------------------------
# fixtures & helpers
# --------------------------------------------------------------------


@pytest.fixture
def fake_redis(monkeypatch) -> _FakeRedis:
    import digital_worker.hitl.registry as mod

    fake = _FakeRedis()
    monkeypatch.setattr(mod.HitlRegistry, "_get_async_redis", lambda self: fake)
    mod._REGISTRY = None
    return fake


@pytest.fixture
def registry(fake_redis):
    import digital_worker.hitl.registry as mod

    return mod.get_hitl_registry()


def _make_agent_info():
    from schema.agent_info import AgentInfo, AgentProto

    return AgentInfo(
        agent_id="agent-x",
        name="Agent X",
        description="测试",
        version="1.0.0",
        proto=AgentProto.AGNO,
        endpoint="https://example.com/agents/x",
        input_schema={"type": "object"},
        output_schema={"type": "object"},
        visible_scope=["public"],
    )


def _make_paused_signal():
    from agno.models.response import ToolExecution
    from agno.run.requirement import RunRequirement
    from digital_worker.types import DigitalWorkerPauseSignal

    tool_execution = ToolExecution(
        tool_call_id="tool-1",
        tool_name="get_user_input",
        requires_user_input=True,
        user_input_schema=[],
    )
    pause_event = MagicMock()
    pause_event.event = "RunPaused"
    pause_event.run_id = "remote-1"
    pause_event.content = ""
    pause_event.tools = None
    pause_event.requirements = [RunRequirement(tool_execution=tool_execution)]
    pause_event.step_requirements = None
    pause_event.executor_requirements = None
    pause_event.is_paused = True
    pause_event.agent_id = "agent-x"
    pause_event.agent_name = "Agent X"
    pause_event.user_input_schema = None
    pause_event.user_feedback_schema = None
    return DigitalWorkerPauseSignal(
        remote_run_id="remote-1",
        pause_event=pause_event,
        accumulated_content="",
        runnable=MagicMock(),
    )


@pytest.fixture
def stub_deps(monkeypatch):
    """stub 掉 JWT / 远程 cancel / stream_remote_continue，聚焦 signal 协议。"""
    from digital_worker.hitl import flow as rt_mod

    fake_issuer = MagicMock()
    fake_issuer.acquire_signing_key = AsyncMock(return_value=b"key")
    monkeypatch.setattr(dw_hitl_flow, "get_jwt_issuer", lambda: fake_issuer)
    monkeypatch.setattr(dw_hitl_flow, "_resolve_auth_token", lambda agent_info, pk: None)
    monkeypatch.setattr(dw_hitl_flow, "schedule_remote_cancel", MagicMock(return_value=None))

    captured: dict[str, Any] = {"continue_calls": 0}

    async def _fake_stream_remote_continue(**kwargs):
        captured["continue_calls"] += 1
        captured["last_kwargs"] = kwargs
        from digital_worker.types import DigitalWorkerTerminalState

        yield DigitalWorkerTerminalState(
            status="completed",
            accumulated_content=kwargs.get("paused_signal").accumulated_content if kwargs.get("paused_signal") else "",
            remote_run_id=kwargs.get("paused_signal").remote_run_id if kwargs.get("paused_signal") else "",
        )

    monkeypatch.setattr(dw_hitl_flow, "stream_remote_continue", _fake_stream_remote_continue)
    return captured


async def _collect(agen, timeout=3.0):
    """消费 async generator 直到终端态或超时。"""
    items: list[Any] = []
    async def _run():
        async for item in agen:
            items.append(item)
    await asyncio.wait_for(_run(), timeout=timeout)
    return items


# --------------------------------------------------------------------
# tests
# --------------------------------------------------------------------


@pytest.mark.asyncio
async def test_no_process_local_wait_state(registry, fake_redis, stub_deps):
    """新流程不在注册表单例保存进程内等待状态。"""
    from digital_worker.hitl.flow import handle_remote_hitl
    from schema.task_events import RemoteAgentHITLRequestEvent

    consumer = asyncio.create_task(_collect(handle_remote_hitl(
        step_id="direct_plan_step",
        agent_info=_make_agent_info(),
        paused_signal=_make_paused_signal(),
        continue_session_id="sess-1",
        user_id="user-1",
        workflow_run_id="wf-1",
    )))
    # 等 request event 被发出
    await asyncio.sleep(0.1)
    assert not registry.__dict__, "新流程不应保存进程内等待状态"
    # 找到 pending 并投递 resume
    hitl_ids = list(fake_redis.sets.get("hitl:by_workflow:wf-1", set()))
    assert hitl_ids, "应已注册 pending 到 workflow index"
    await registry.enqueue_hitl_signal(hitl_ids[0], signal_type="resume", payload={"user_inputs": []})
    items = await consumer
    assert any(isinstance(i, RemoteAgentHITLRequestEvent) for i in items)
    assert items[-1].status == "completed"
    # 正常完成后已清理
    assert f"hitl:pending:{hitl_ids[0]}" not in fake_redis.hashes


@pytest.mark.asyncio
async def test_resume_drives_continue_and_cleanup(registry, fake_redis, stub_deps):
    """resume claim 成功 → apply payload → stream_remote_continue → completed → 清理。"""
    from digital_worker.hitl.flow import handle_remote_hitl

    consumer = asyncio.create_task(_collect(handle_remote_hitl(
        step_id="step-1",
        agent_info=_make_agent_info(),
        paused_signal=_make_paused_signal(),
        continue_session_id="sess-1",
        user_id="user-1",
        workflow_run_id="wf-resume",
    )))
    await asyncio.sleep(0.1)
    hitl_id = list(fake_redis.sets["hitl:by_workflow:wf-resume"])[0]
    await registry.enqueue_hitl_signal(hitl_id, signal_type="resume", payload={"user_inputs": [{"name": "a"}]})
    items = await consumer
    assert items[-1].status == "completed"
    assert stub_deps["continue_calls"] == 1
    # 清理：pending 与 resume 邮箱均已删
    assert f"hitl:pending:{hitl_id}" not in fake_redis.hashes
    assert f"hitl:resume:{hitl_id}" not in fake_redis.strings


@pytest.mark.asyncio
async def test_resume_cleans_before_terminal_is_yielded(registry, fake_redis, stub_deps):
    """上游收到终态后立即停止迭代时，HITL Redis key 也必须已经清理。"""
    from digital_worker.hitl.flow import handle_remote_hitl
    from digital_worker.types import DigitalWorkerTerminalState

    stream = handle_remote_hitl(
        step_id="step-1",
        agent_info=_make_agent_info(),
        paused_signal=_make_paused_signal(),
        continue_session_id="sess-1",
        user_id="user-1",
        workflow_run_id="wf-stop-at-terminal",
    )
    try:
        await anext(stream)
        hitl_id = next(iter(fake_redis.sets["hitl:by_workflow:wf-stop-at-terminal"]))
        await registry.enqueue_hitl_signal(
            hitl_id,
            signal_type="resume",
            payload={"user_inputs": [{"name": "a"}]},
        )

        while True:
            item = await anext(stream)
            if isinstance(item, DigitalWorkerTerminalState):
                break

        # 生产调用方在这里立即 return，不会再次恢复 handle_remote_hitl。
        assert f"hitl:pending:{hitl_id}" not in fake_redis.hashes
        assert f"hitl:resume:{hitl_id}" not in fake_redis.strings
        assert hitl_id not in fake_redis.sets.get(
            "hitl:by_workflow:wf-stop-at-terminal", set()
        )
    finally:
        await stream.aclose()


@pytest.mark.asyncio
async def test_cancel_signal_wakes_owner(registry, fake_redis, stub_deps):
    """cancel signal 唤醒 owner → 远程 cancel 调度 + cancelled 终态 + 清理。"""
    from digital_worker.hitl.flow import handle_remote_hitl

    consumer = asyncio.create_task(_collect(handle_remote_hitl(
        step_id="step-1",
        agent_info=_make_agent_info(),
        paused_signal=_make_paused_signal(),
        continue_session_id="sess-1",
        user_id="user-1",
        workflow_run_id="wf-cancel",
    )))
    await asyncio.sleep(0.1)
    hitl_id = list(fake_redis.sets["hitl:by_workflow:wf-cancel"])[0]
    await registry.enqueue_hitl_signal(hitl_id, signal_type="cancel", reason="user cancelled")
    items = await consumer
    assert items[-1].status == "cancelled"
    assert "user cancelled" in (items[-1].error_message or "")
    # schedule_remote_cancel 被调用
    from digital_worker.hitl import flow as rt_mod
    dw_hitl_flow.schedule_remote_cancel.assert_called()
    # claim 成功的终态 signal → consumer 清理
    assert f"hitl:pending:{hitl_id}" not in fake_redis.hashes


@pytest.mark.asyncio
async def test_stale_resume_claim_fails_then_cancel(registry, fake_redis, stub_deps, monkeypatch):
    """resume 被 cancel 覆盖：claim 旧 resume 失败，丢弃后消费 cancel。"""
    from digital_worker.hitl.flow import handle_remote_hitl

    # 让第一次 claim（陈旧 resume）失败，第二次 claim（cancel）走真实逻辑。
    # 这样确定性地模拟"owner 观察到 resume 后、claim 前被 cancel 覆盖"。
    real_claim = registry.claim_hitl_signal
    claim_calls = {"n": 0}

    async def _flaky_claim(hitl_id, *, expected_state, expected_signal_id):
        claim_calls["n"] += 1
        if claim_calls["n"] == 1:
            return False  # 陈旧 resume claim 失败
        return await real_claim(hitl_id, expected_state=expected_state, expected_signal_id=expected_signal_id)

    monkeypatch.setattr(registry, "claim_hitl_signal", _flaky_claim)

    consumer = asyncio.create_task(_collect(handle_remote_hitl(
        step_id="step-1",
        agent_info=_make_agent_info(),
        paused_signal=_make_paused_signal(),
        continue_session_id="sess-1",
        user_id="user-1",
        workflow_run_id="wf-stale",
    ), timeout=8))
    await asyncio.sleep(0.15)
    hitl_id = list(fake_redis.sets["hitl:by_workflow:wf-stale"])[0]
    # 先入队 resume（owner 取出但 claim 失败）
    assert await registry.enqueue_hitl_signal(hitl_id, signal_type="resume", payload={}) == "ok"
    # 等 owner 完成一轮 2s 轮询并观察到 resume，再让 cancel 覆盖旧 signal。
    await asyncio.sleep(2.3)
    # cancel 覆盖（旧 resume_sid 失效），owner 下一轮轮询取到 cancel
    assert await registry.enqueue_hitl_signal(hitl_id, signal_type="cancel", reason="r") == "ok"
    items = await consumer
    # 最终应消费 cancel（cancelled 终态），而非 apply 陈旧 resume
    assert items[-1].status == "cancelled"
    # stream_remote_continue 不应被调用（陈旧 resume 未 apply）
    assert stub_deps["continue_calls"] == 0


@pytest.mark.asyncio
async def test_local_deadline_waits_for_reaper_signal(
    registry, fake_redis, stub_deps, monkeypatch
):
    """本地 deadline 到达后继续等待，直到 reaper 投递 timeout signal。"""
    from digital_worker.hitl import flow as rt_mod
    from digital_worker.hitl.flow import handle_remote_hitl

    # 把 max_wait 压到极小，验证 owner 不再自行构造 timeout。
    monkeypatch.setattr(rt_mod, "read_hitl_max_wait_seconds", lambda: 1)
    consumer = asyncio.create_task(_collect(handle_remote_hitl(
        step_id="step-1",
        agent_info=_make_agent_info(),
        paused_signal=_make_paused_signal(),
        continue_session_id="sess-1",
        user_id="user-1",
        workflow_run_id="wf-timeout",
    ), timeout=10))
    await asyncio.sleep(1.2)
    assert not consumer.done()
    hitl_id = next(iter(fake_redis.sets["hitl:by_workflow:wf-timeout"]))
    assert await registry.enqueue_hitl_signal(
        hitl_id,
        signal_type="timeout",
        reason="hitl timeout",
    ) == "ok"
    items = await consumer
    assert items[-1].status == "cancelled"
    assert items[-1].error_message == "hitl timeout"
    dw_hitl_flow.schedule_remote_cancel.assert_called()


@pytest.mark.asyncio
async def test_cancelled_error_preserves_snapshot(registry, fake_redis, stub_deps):
    """task 被取消时保留 snapshot，不清理 pending/signal。"""
    from digital_worker.hitl.flow import handle_remote_hitl

    task = asyncio.create_task(_collect(handle_remote_hitl(
        step_id="step-1",
        agent_info=_make_agent_info(),
        paused_signal=_make_paused_signal(),
        continue_session_id="sess-1",
        user_id="user-1",
        workflow_run_id="wf-cancel-err",
    ), timeout=30))
    await asyncio.sleep(0.15)
    hitl_id = list(fake_redis.sets["hitl:by_workflow:wf-cancel-err"])[0]
    assert f"hitl:pending:{hitl_id}" in fake_redis.hashes  # pending 存在
    task.cancel()
    with pytest.raises((asyncio.CancelledError, asyncio.TimeoutError)):
        await task
    # snapshot 保留（未清理），供 reaper/TTL 收尾
    assert f"hitl:pending:{hitl_id}" in fake_redis.hashes


@pytest.mark.asyncio
async def test_nested_hitl_new_hitl_id(registry, fake_redis, stub_deps, monkeypatch):
    """嵌套 HITL：第二次 resume 使用新 hitl_id，不消费第一次残留 signal。"""
    from digital_worker.hitl import flow as rt_mod
    from digital_worker.hitl.flow import handle_remote_hitl
    from digital_worker.types import DigitalWorkerPauseSignal, DigitalWorkerTerminalState

    call_count = {"n": 0}

    async def _fake_stream_remote_continue(**kwargs):
        call_count["n"] += 1
        if call_count["n"] == 1:
            # 第一次续跑：远端再次 paused → 嵌套 HITL
            yield DigitalWorkerPauseSignal(
                remote_run_id="remote-1",
                pause_event=kwargs["paused_signal"].pause_event,
                accumulated_content="",
                runnable=MagicMock(),
            )
        else:
            yield DigitalWorkerTerminalState(status="completed", remote_run_id="remote-1")

    monkeypatch.setattr(dw_hitl_flow, "stream_remote_continue", _fake_stream_remote_continue)

    consumer = asyncio.create_task(_collect(handle_remote_hitl(
        step_id="step-1",
        agent_info=_make_agent_info(),
        paused_signal=_make_paused_signal(),
        continue_session_id="sess-1",
        user_id="user-1",
        workflow_run_id="wf-nested",
    ), timeout=10))
    await asyncio.sleep(0.15)
    # 第一次 resume
    first_hitl = list(fake_redis.sets["hitl:by_workflow:wf-nested"])[0]
    await registry.enqueue_hitl_signal(first_hitl, signal_type="resume", payload={"user_inputs": []})
    # owner 轮询周期为 2s，等待第一轮 resume 续跑完成并创建嵌套 HITL。
    await asyncio.sleep(2.3)
    # 第一轮 pending 应已清理，新一轮 pending 应已创建（新 hitl_id）
    assert f"hitl:pending:{first_hitl}" not in fake_redis.hashes, "嵌套前应清理第一轮 pending"
    second_hitls = [h for h in fake_redis.sets.get("hitl:by_workflow:wf-nested", set()) if h != first_hitl]
    assert len(second_hitls) == 1, "应创建新的 hitl_id"
    second_hitl = second_hitls[0]
    assert second_hitl != first_hitl
    # 第二次 resume
    await registry.enqueue_hitl_signal(second_hitl, signal_type="resume", payload={"user_inputs": []})
    items = await consumer
    assert items[-1].status == "completed"


@pytest.mark.asyncio
async def test_pending_cleaned_exits_with_cancelled_terminal(registry, fake_redis, stub_deps):
    """pending 被外部清理（acancel_run / reaper 兜底 / TTL）后，owner 不再无限轮询，
    而是按 cancelled 终态退出，使 workflow 能走到最终保存完整 run events。

    缺陷场景：``OrchestrationWorkflow.acancel_run`` 的 ``finalize_cancelled_workflow``
    在 owner claim 终态 signal 之前删除 pending，owner 轮询永远拿不到 signal →
    无限卡死 → workflow 卡在 HITL 等待、内存中的 run events 无法最终落库
    （DB 只剩 [RemoteAgentHITLRequest, WorkflowCancelled]）。
    """
    from digital_worker.hitl.flow import handle_remote_hitl
    from digital_worker.types import DigitalWorkerTerminalState

    consumer = asyncio.create_task(_collect(
        handle_remote_hitl(
            step_id="step-1",
            agent_info=_make_agent_info(),
            paused_signal=_make_paused_signal(),
            continue_session_id="sess-1",
            user_id="user-1",
            workflow_run_id="wf-pending-cleaned",
        ),
        timeout=6,
    ))
    await asyncio.sleep(0.1)
    hitl_id = list(fake_redis.sets["hitl:by_workflow:wf-pending-cleaned"])[0]
    assert f"hitl:pending:{hitl_id}" in fake_redis.hashes

    # 模拟顶层取消收尾：owner 尚未领取时清理本工作流的 HITL 临时键。
    await registry.finalize_cancelled_workflow("wf-pending-cleaned")
    assert f"hitl:pending:{hitl_id}" not in fake_redis.hashes

    items = await consumer
    terminal = items[-1]
    assert isinstance(terminal, DigitalWorkerTerminalState)
    assert terminal.status == "cancelled"
    # workflow 已取消 → fire-and-forget 通知远端数字员工 cancel
    from digital_worker.hitl import flow as rt_mod

    dw_hitl_flow.schedule_remote_cancel.assert_called()


@pytest.mark.asyncio
async def test_poll_reports_pending_missing_after_cleanup(registry, fake_redis):
    """pending 被清理后轮询结果标记 pending_exists=False，owner 据此区分等待与清理。"""
    from digital_worker.hitl.flow import handle_remote_hitl

    consumer = asyncio.create_task(_collect(
        handle_remote_hitl(
            step_id="step-1",
            agent_info=_make_agent_info(),
            paused_signal=_make_paused_signal(),
            continue_session_id="sess-1",
            user_id="user-1",
            workflow_run_id="wf-pending-exists",
        ),
        timeout=6,
    ))
    await asyncio.sleep(0.1)
    hitl_id = list(fake_redis.sets["hitl:by_workflow:wf-pending-exists"])[0]
    assert (await registry.poll_hitl_signal(hitl_id)).pending_exists is True
    await registry.finalize_cancelled_workflow("wf-pending-exists")
    assert (await registry.poll_hitl_signal(hitl_id)).pending_exists is False
    # 清理消费 task，避免悬挂
    consumer.cancel()
    try:
        await consumer
    except (asyncio.CancelledError, Exception):  # noqa: BLE001
        pass


@pytest.mark.asyncio
async def test_refresh_pending_ttl_false_exits_with_cancelled(registry, fake_redis, stub_deps, monkeypatch):
    """``refresh_pending_ttl`` 返回 False（pending 在轮询判定后、心跳刷新前
    被清理的竞态窗口）时，owner 立即按 cancelled 终态退出，而非无限轮询。

    覆盖 review 指出的 write-after-delete 窗口：若窗口内 pending 被
    acancel_run / reaper / TTL 清理，旧实现会无条件 HSET 复活 pending hash，
    owner 从此无限卡死；现在只发 EXPIRE，key 不存在时返回 False，owner 据此退出。
    """
    from unittest.mock import AsyncMock

    from digital_worker.hitl.flow import handle_remote_hitl
    from digital_worker.types import DigitalWorkerTerminalState

    # 模拟竞态窗口：轮询时 pending 尚在，但心跳刷新时已被清理
    monkeypatch.setattr(registry, "refresh_pending_ttl", AsyncMock(return_value=False))
    # 心跳间隔压为 0，确保 wait loop 首轮即进入 heartbeat 分支并命中该窗口
    import digital_worker.hitl.flow as rt_mod

    monkeypatch.setattr(dw_hitl_waiter, "_HITL_HEARTBEAT_INTERVAL_SECONDS", 0.0)

    consumer = asyncio.create_task(_collect(
        handle_remote_hitl(
            step_id="step-1",
            agent_info=_make_agent_info(),
            paused_signal=_make_paused_signal(),
            continue_session_id="sess-1",
            user_id="user-1",
            workflow_run_id="wf-heartbeat-gone",
        ),
        timeout=6,
    ))
    await asyncio.sleep(0.1)
    items = await consumer
    terminal = items[-1]
    assert isinstance(terminal, DigitalWorkerTerminalState)
    assert terminal.status == "cancelled"
    from digital_worker.hitl import flow as rt_mod2

    dw_hitl_flow.schedule_remote_cancel.assert_called()
