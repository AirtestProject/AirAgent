"""流生命周期与观察者之间的独立契约，不依赖计费、L3 或追踪状态。"""

import asyncio
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
from agno.agent import RemoteAgent
from agno.run.agent import RunCompletedEvent, RunPausedEvent

from digital_worker import streaming
from digital_worker.hitl.registry import HitlRegistry
from digital_worker.streaming import StreamingContext, iter_streaming_events
from digital_worker.types import DigitalWorkerPauseSignal
from digital_worker.transport import RemoteStreamResumeState
from schema.agent_info import AgentInfo


class RecordingObserver:
    """记录流发布的观察点，证明核心可独立于具体观察者运行。"""

    def __init__(self, fail_at=None):
        self.effects = []
        self.fail_at = fail_at
        self.remote_states = []

    def on_event(self, event, event_name, remote_run_id, remote_session_state, *, paused):
        self.effects.append(("event", event_name, remote_run_id, paused))
        assert getattr(event, "session_state", None) is None
        self.remote_states.append(remote_session_state)
        if self.fail_at == "event":
            raise ValueError("observer failed")

    def on_delivered(self, event, event_name):
        self.effects.append(("delivered", event_name))
        if self.fail_at == "delivered":
            raise ValueError("observer failed")

    def on_stopped(self, outcome):
        self.effects.append(("stopped", outcome.reason))

    resume_state = None

    async def on_remote_run_id(self, remote_run_id):
        pass

    async def process(self, event, event_name, identity):
        return (event,)

    async def finish(self, outcome):
        return ()

    def settle_output(self, terminal):
        pass


@pytest.fixture
def context(monkeypatch):
    """仅替换外部取消存储，流身份算法和生命周期使用真实实现。"""
    monkeypatch.setattr(streaming, "get_cancel_registry", lambda: SimpleNamespace(
        register_child=AsyncMock(), unregister_child=AsyncMock(),
    ))
    return StreamingContext(
        step_id="step", agent_info=AgentInfo(
            agent_id="worker", name="worker", endpoint="http://remote",
            version="1", visible_scope=["public"],
        ),
        runnable=RemoteAgent(base_url="http://remote", agent_id="worker"),
        auth_token_provider=lambda: None, parent_run_id="parent",
        is_workflow_cancelled=AsyncMock(return_value=False),
    )


@pytest.mark.asyncio
async def test_observation_phases_and_detachment_precede_delivery(context):
    """先脱敏再观测，恢复拉取后才发布已交付通知，核心不要求具体采集器。"""
    remote_state = {"secret": "private"}
    observer = RecordingObserver()
    closed = []

    async def events():
        try:
            yield RunCompletedEvent(run_id="remote", session_state=remote_state)
        finally:
            closed.append(True)

    stream = iter_streaming_events(events(), context=context, observers=observer)
    event = await anext(stream)
    assert event.run_id == "step:remote:parent"
    assert event.session_state is None
    assert observer.remote_states == [remote_state]
    assert observer.effects == [("event", "RunCompleted", "remote", False)]
    terminal = await anext(stream)
    assert terminal.status == "completed"
    assert terminal.metrics is None
    assert closed == [True]
    assert observer.effects == [
        ("event", "RunCompleted", "remote", False),
        ("delivered", "RunCompleted"),
        ("stopped", "completed"),
    ]
    await stream.aclose()


@pytest.mark.asyncio
async def test_close_only_finishes_observation_not_undelivered_effects(context):
    """交付后立即关闭不伪造终态，也不运行交付后的观察点。"""
    observer = RecordingObserver()
    closed = []

    async def events():
        try:
            yield RunCompletedEvent(run_id="remote")
        finally:
            closed.append(True)

    stream = iter_streaming_events(events(), context=context, observers=observer)
    await anext(stream)
    await stream.aclose()
    assert closed == [True]
    assert observer.effects == [
        ("event", "RunCompleted", "remote", False),
        ("stopped", "closed"),
    ]


@pytest.mark.asyncio
async def test_pause_is_observed_without_being_delivered_as_normal_event(context):
    """暂停事件脱敏和观测后转为暂停信号，不发送普通交付通知或执行终态。"""
    observer = RecordingObserver()
    closed = []

    async def events():
        try:
            event = RunPausedEvent(run_id="remote")
            event.session_state = {"private": True}
            yield event
        finally:
            closed.append(True)

    result = [event async for event in iter_streaming_events(
        events(), context=context, observers=observer,
    )]
    assert len(result) == 1
    assert isinstance(result[0], DigitalWorkerPauseSignal)
    assert result[0].pause_event.session_state is None
    assert observer.effects == [
        ("event", "RunPaused", "remote", True),
        ("stopped", "paused"),
    ]
    assert closed == [True]


@pytest.mark.asyncio
async def test_close_after_pause_keeps_registration_without_duplicate_stop(
    context, monkeypatch,
):
    """上层收到暂停后关闭本轮流：不重复广播暂停收尾，父子关联留给 HITL 取消级联。"""
    observer = RecordingObserver()
    registry = SimpleNamespace(register_child=AsyncMock(), unregister_child=AsyncMock())
    monkeypatch.setattr(streaming, "get_cancel_registry", lambda: registry)

    async def events():
        yield RunPausedEvent(run_id="remote")

    stream = iter_streaming_events(events(), context=context, observers=observer)
    assert isinstance(await anext(stream), DigitalWorkerPauseSignal)
    await stream.aclose()
    assert observer.effects[-1:] == [("stopped", "paused")]
    # 暂停不是终态：关闭本轮消费方不得摘除关联，父 run 取消时仍要能级联到远端。
    registry.unregister_child.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["event", "delivered"])
async def test_observer_failure_closes_source_and_unregisters(context, monkeypatch, phase):
    """响应失败继续抛出，但不能遗留已打开的远端流或父子取消关联。"""
    registry = SimpleNamespace(register_child=AsyncMock(), unregister_child=AsyncMock())
    monkeypatch.setattr(streaming, "get_cancel_registry", lambda: registry)
    observer = RecordingObserver(fail_at=phase)
    closed = []

    async def events():
        try:
            yield RunCompletedEvent(run_id="remote")
        finally:
            closed.append(True)

    with pytest.raises(ValueError, match="observer failed"):
        _ = [event async for event in iter_streaming_events(
            events(), context=context, observers=observer,
        )]
    assert closed == [True]
    registry.unregister_child.assert_awaited_once_with("parent", "remote")
    assert observer.effects[-1] == ("stopped", "exception")


@pytest.mark.asyncio
async def test_initial_registration_failure_closes_even_unstarted_source(context, monkeypatch):
    """续跑的初始关联登记失败时，尚未开始拉取的流也要释放。"""
    registry = SimpleNamespace(
        register_child=AsyncMock(side_effect=ValueError("register failed")),
        unregister_child=AsyncMock(),
    )
    monkeypatch.setattr(streaming, "get_cancel_registry", lambda: registry)
    source = SimpleNamespace(__anext__=AsyncMock(), aclose=AsyncMock())
    observer = RecordingObserver()
    with pytest.raises(ValueError, match="register failed"):
        _ = [event async for event in iter_streaming_events(
            source, context=context, observers=observer, initial_remote_run_id="remote",
        )]
    source.aclose.assert_awaited_once()
    source.__anext__.assert_not_awaited()
    registry.unregister_child.assert_awaited_once_with("parent", "remote")


@pytest.mark.asyncio
async def test_remote_source_closes_before_terminal_delivery(context):
    """终态交付前关闭本轮响应，不依赖调用方继续拉取。"""
    effects = []

    async def events():
        try:
            yield RunCompletedEvent(run_id="remote")
        finally:
            effects.append("close")

    stream = iter_streaming_events(
        events(), context=context, observers=RecordingObserver(),
    )
    try:
        await anext(stream)
        assert (await anext(stream)).status == "completed"
        assert effects == ["close"]
    finally:
        await stream.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["on_event", "on_delivered"])
async def test_observer_network_failure_does_not_reconnect(context, monkeypatch, phase):
    """只有远端拉取故障可以续接，观察响应抛出的连接错误必须直接传播。"""
    observer = RecordingObserver()
    reconnect = Mock()
    monkeypatch.setattr(streaming, "_build_resume_stream", reconnect)

    def fail(*args, **kwargs):
        raise httpx.ConnectError("observer network failed")

    monkeypatch.setattr(observer, phase, fail)
    resume_state = RemoteStreamResumeState()
    resume_state.background_active = True
    closed = []

    async def events():
        try:
            yield RunCompletedEvent(run_id="remote")
        finally:
            closed.append(True)

    with pytest.raises(httpx.ConnectError, match="observer network failed"):
        _ = [event async for event in iter_streaming_events(
            events(), context=context, observers=observer, stream_resume_state=resume_state,
        )]
    reconnect.assert_not_called()
    assert closed == [True]


@pytest.mark.asyncio
async def test_registry_query_failure_remains_conservative(context, monkeypatch):
    """注入原存储查询，存储失败仍保守返回并在下个有效检查点重查。"""
    exists = AsyncMock(side_effect=RuntimeError("store unavailable"))
    monkeypatch.setattr(
        HitlRegistry, "_get_async_redis", lambda self: SimpleNamespace(exists=exists),
    )
    monkeypatch.setattr(streaming, "monotonic", Mock(side_effect=[1000.0, 1001.0]))
    context = replace(
        context, workflow_run_id="workflow",
        is_workflow_cancelled=HitlRegistry().is_workflow_cancelled,
    )

    async def events():
        yield SimpleNamespace(event="RunContent", run_id="remote", content="delta")
        yield RunCompletedEvent(run_id="remote")

    result = [item async for item in iter_streaming_events(
        events(), context=context, observers=RecordingObserver(),
    )]
    assert result[-1].status == "completed"
    assert exists.await_count == 2


@pytest.mark.asyncio
async def test_cancel_query_waits_for_existing_event_checkpoint(context):
    """等待远端事件期间不启动独立取消查询，事件到达后才在既有检查点检测。"""
    entered = asyncio.Event()
    release = asyncio.Event()
    query = AsyncMock(return_value=False)
    context = replace(context, workflow_run_id="workflow", is_workflow_cancelled=query)

    async def events():
        entered.set()
        await release.wait()
        yield RunCompletedEvent(run_id="remote")

    stream = iter_streaming_events(events(), context=context, observers=RecordingObserver())
    pending = asyncio.create_task(anext(stream))
    try:
        await entered.wait()
        await asyncio.sleep(0)
        query.assert_not_awaited()
        release.set()
        await pending
        query.assert_awaited_once_with("workflow")
    finally:
        release.set()
        await pending
        await stream.aclose()
