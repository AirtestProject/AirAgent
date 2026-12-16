"""事件消费各退出分支的副作用顺序特征测试。"""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from agno.agent import RemoteAgent
from agno.exceptions import RemoteServerUnavailableError, RunCancelledException
from agno.run.agent import RunCompletedEvent, RunPausedEvent

from digital_worker.types import DigitalWorkerPauseSignal, DigitalWorkerTerminalState
from digital_worker import stream_observers, streaming
from schema.agent_info import AgentInfo
from streaming_helpers import drive_stream


@pytest.mark.asyncio
@pytest.mark.parametrize("exit_kind", [
    "completed", "error", "cancelled", "timeout", "exception", "cross_cancel", "paused",
])
async def test_exit_side_effect_sequence(monkeypatch, exit_kind):
    """按实际基线保留不对称清理，不把暂停和跨进程取消伪装成普通终态。"""
    effects = []
    agent = AgentInfo(
        agent_id="worker", name="worker", endpoint="http://remote/agents/worker",
        version="1", visible_scope=["public"],
    )
    cancel_registry = SimpleNamespace(
        register_child=AsyncMock(),
        unregister_child=AsyncMock(side_effect=lambda *args: effects.append("unbind")),
    )
    hitl_registry = SimpleNamespace(
        is_workflow_cancelled=AsyncMock(return_value=exit_kind == "cross_cancel"),
    )
    usage = SimpleNamespace(
        complete_remote=lambda **kwargs: effects.append(f"usage:{kwargs['is_error']}"),
    )
    monkeypatch.setattr(streaming, "get_cancel_registry", lambda: cancel_registry)
    monkeypatch.setattr(stream_observers, "begin_run", lambda *args, **kwargs: usage)
    monkeypatch.setattr(
        stream_observers.DigitalWorkerTracer, "close", lambda self: effects.append("span"),
    )
    monkeypatch.setattr(streaming, "schedule_remote_cancel", lambda **kwargs: effects.append("cancel"))
    monkeypatch.setattr(streaming, "get_jwt_issuer", lambda: SimpleNamespace(
        acquire_signing_key=AsyncMock(return_value=None),
    ))

    async def check_cancel(run_id):
        if exit_kind == "cancelled":
            raise RunCancelledException("cancel")

    monkeypatch.setattr(streaming, "araise_if_cancelled", check_cancel)

    async def events():
        if exit_kind == "exception":
            raise ValueError("broken")
        if exit_kind == "timeout":
            raise RemoteServerUnavailableError(
                "timeout", original_error=httpx.ReadTimeout("idle"),
            )
        if exit_kind == "paused":
            yield RunPausedEvent(run_id="remote")
        elif exit_kind == "error":
            yield SimpleNamespace(event="RunError", run_id="remote", content="error")
        else:
            yield RunCompletedEvent(run_id="remote")

    stream = drive_stream(
        step_id="step", agent_info=agent,
        runnable=RemoteAgent(base_url="http://remote", agent_id="worker"),
        stream=events(), initial_remote_run_id="remote",
        parent_run_id="parent", workflow_run_id="workflow",
        session_state={},
        is_workflow_cancelled=hitl_registry.is_workflow_cancelled,
    )
    if exit_kind == "exception":
        with pytest.raises(ValueError, match="broken"):
            _ = [event async for event in stream]
        assert effects == ["span", "unbind"]
        return
    result = [event async for event in stream]
    expected = {
        "completed": ["unbind", "span", "usage:False"],
        "error": ["unbind", "span", "usage:True"],
        "cancelled": ["cancel", "unbind", "usage:False", "span"],
        "timeout": ["unbind", "usage:True", "span"],
        "cross_cancel": ["cancel", "unbind", "span"],
        "paused": ["span"],
    }
    assert effects == expected[exit_kind]
    assert isinstance(result[-1], (
        DigitalWorkerPauseSignal if exit_kind == "paused" else DigitalWorkerTerminalState
    ))


@pytest.mark.asyncio
async def test_consumer_close_does_not_move_post_yield_effects(monkeypatch):
    """消费者在完成事件后关闭时不提前累计 metrics 或合成终态。"""
    observed = []
    monkeypatch.setattr(stream_observers, "RemoteMetricsAccumulator", lambda: SimpleNamespace(
        observe_completed=lambda event: observed.append("metrics"),
    ))
    async def events():
        yield RunCompletedEvent(run_id="remote")

    stream = drive_stream(
        step_id="step",
        agent_info=AgentInfo(
            agent_id="worker", name="worker", endpoint="http://remote",
            version="1", visible_scope=["public"],
        ),
        runnable=RemoteAgent(base_url="http://remote", agent_id="worker"),
        stream=events(),
    )
    await anext(stream)
    assert observed == []
    await stream.aclose()
    assert observed == []
