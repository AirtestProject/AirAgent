"""数字员工真实请求边界、目标类型解析与重试安全契约。"""

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from agno.agent import RemoteAgent
from agno.models.response import ToolExecution
from agno.run.agent import RunPausedEvent

import agno.client.os as client_module
import configuration
import digital_worker.streaming as streaming
import digital_worker.recovery as recovery
import digital_worker.worker as worker_module
from digital_worker.types import DigitalWorkerPauseSignal, DigitalWorkerTerminalState
from digital_worker.worker import DigitalWorker
from schema.agent_info import AgentInfo


@pytest.fixture
def agent():
    """提供符合 endpoint 约定的配置，避免测试触发远端类型探测。"""
    return AgentInfo(
        agent_id="worker", name="worker", endpoint="http://remote/agents/worker",
        version="1", visible_scope=["public"],
    )


@pytest.fixture(autouse=True)
def isolate_dependencies(monkeypatch):
    """隔离外部存储与能力探测，保留真实请求、事件和恢复实现。"""
    monkeypatch.setattr(
        configuration, "get_active_config",
        lambda: SimpleNamespace(digital_worker_enable_background=False),
    )
    monkeypatch.setattr(
        worker_module, "get_hitl_registry",
        lambda: SimpleNamespace(is_workflow_cancelled=AsyncMock(return_value=False)),
    )
    monkeypatch.setattr(recovery, "DEFAULT_BACKOFF_BASE_SECONDS", 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["agent", "team", "workflow"])
async def test_conforming_endpoint_runs_declared_kind_only(monkeypatch, kind):
    """URL 已声明类型时只启动唯一目标，不再探测或回退其他类型。"""
    agent = AgentInfo(
        agent_id="worker", name="worker",
        endpoint=f"http://remote/{kind}s/worker",
        version="1", visible_scope=["public"],
    )
    paths = []
    event_name = {
        "agent": "RunCompleted", "team": "TeamRunCompleted",
        "workflow": "WorkflowCompleted",
    }[kind]

    def respond(request):
        assert b"is_workflow_cancelled" not in request.content
        paths.append(request.url.path)
        data = json.dumps({"event": event_name, "run_id": "remote"})
        return httpx.Response(200, text=f"data: {data}\n\n")

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        monkeypatch.setattr(client_module, "get_default_async_client", lambda: client)
        items = [item async for item in DigitalWorker(agent).arun(
            "task", step_id="step", run_session_id=None, user_id=None,
        )]
    assert items[-1].status == "completed"
    assert paths == [f"/{kind}s/worker/runs"]


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [401, 403, 500, 502, 503])
async def test_http_failure_never_restarts_ambiguous_execution(
    monkeypatch, agent, status,
):
    """鉴权失败及执行状态不明的服务端错误只发送一次启动请求。"""
    commands = []

    def respond(request):
        commands.append(request)
        return httpx.Response(status)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        monkeypatch.setattr(client_module, "get_default_async_client", lambda: client)
        with pytest.raises(httpx.HTTPStatusError) as raised:
            _ = [item async for item in DigitalWorker(agent).arun(
                "side-effecting task", step_id="step",
                run_session_id="session", user_id=None,
            )]
    assert raised.value.response.status_code == status
    assert len(commands) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [404, 405])
async def test_http_mismatch_before_event_never_falls_back(monkeypatch, agent, status):
    """首个事件前的 404/405 也不再切换类型：URL 已确定唯一目标。"""
    runnables = []

    async def events(**kwargs):
        runnables.append(kwargs["runnable"])
        response = httpx.Response(
            status, request=httpx.Request("POST", "http://remote/agents/worker/runs")
        )
        response.raise_for_status()
        yield

    monkeypatch.setattr(worker_module, "stream_remote_run", events)
    with pytest.raises(httpx.HTTPStatusError):
        _ = [item async for item in DigitalWorker(agent).arun(
            "task", step_id="step", run_session_id=None, user_id=None,
        )]
    assert len(runnables) == 1
    assert runnables[0].agent_id == "worker"


@pytest.mark.asyncio
async def test_unresolved_target_fails_without_starting_run(monkeypatch, agent):
    """目标类型探测不到时直接产出配置错误终态，不发送任何 run 请求。"""
    async def unresolved(_agent):
        return None

    async def unexpected(**kwargs):
        raise AssertionError("目标类型未解析时不应启动远端 run")
        yield

    monkeypatch.setattr(worker_module, "resolve_remote_target", unresolved)
    monkeypatch.setattr(worker_module, "stream_remote_run", unexpected)
    items = [item async for item in DigitalWorker(agent).arun(
        "task", step_id="step", run_session_id=None, user_id=None,
    )]
    assert len(items) == 1
    assert items[0].status == "error"
    assert items[0].error_kind == "config_error"
    assert "DIGITAL_WORKER_TARGET_UNRESOLVED" in items[0].error_message


@pytest.mark.asyncio
async def test_first_event_is_delivered_before_completion(monkeypatch, agent):
    """目标确定后立刻交付首个事件，不等待远端运行结束。"""
    release = asyncio.Event()
    first_event_seen = asyncio.Event()

    async def events(**kwargs):
        first_event_seen.set()
        yield SimpleNamespace(event="RunStarted", run_id="remote")
        await release.wait()
        yield DigitalWorkerTerminalState(status="completed")

    monkeypatch.setattr(worker_module, "stream_remote_run", events)
    stream = DigitalWorker(agent).arun(
        "task", step_id="step", run_session_id=None, user_id=None,
    )
    pending = asyncio.create_task(anext(stream))
    try:
        await asyncio.wait_for(first_event_seen.wait(), 1)
        await asyncio.sleep(0)
        assert pending.done()
        assert pending.result().event == "RunStarted"
    finally:
        release.set()
        await pending
        await stream.aclose()


@pytest.mark.asyncio
async def test_observation_failure_after_execution_never_restarts(monkeypatch, agent):
    """运行已完成后观测失败，仍保留原异常且不重新执行。"""
    attempts = []
    runnable = RemoteAgent(base_url="http://remote", agent_id="worker")

    async def events():
        attempts.append("started")
        yield SimpleNamespace(event="RunStarted", run_id="remote")
        yield SimpleNamespace(event="RunCompleted", run_id="remote", metrics=None)

    def on_delivered(self, event, event_name):
        if event_name == "RunCompleted":
            raise httpx.ConnectError("observation failed")

    monkeypatch.setattr(runnable, "arun", lambda *args, **kwargs: events())
    monkeypatch.setattr(
        worker_module, "build_remote_runnable", lambda *args, **kwargs: runnable,
    )
    monkeypatch.setattr(
        streaming.StreamObservers, "on_delivered", on_delivered,
    )
    with pytest.raises(httpx.ConnectError, match="observation failed"):
        _ = [item async for item in DigitalWorker(agent).arun(
            "task", step_id="step", run_session_id=None, user_id=None,
        )]
    assert len(attempts) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("retry_enabled", [True, False])
async def test_close_public_stream_closes_owned_execution(
    monkeypatch, agent, retry_enabled,
):
    """关闭公共流时同步关闭底层生成器，不依赖垃圾回收或恢复开关。"""
    closed = []
    children = []

    async def events(**kwargs):
        try:
            yield SimpleNamespace(event="RunContent", content="content")
        finally:
            closed.append("closed")

    def open_events(**kwargs):
        child = events(**kwargs)
        children.append(child)
        return child

    monkeypatch.setattr(recovery, "DEFAULT_RETRY_ENABLED", retry_enabled)
    monkeypatch.setattr(worker_module, "stream_remote_run", open_events)
    stream = DigitalWorker(agent).arun(
        "task", step_id="step", run_session_id=None, user_id=None,
    )
    try:
        await anext(stream)
        await stream.aclose()
        assert closed == ["closed"]
    finally:
        await stream.aclose()
        for child in children:
            await child.aclose()


@pytest.mark.asyncio
async def test_pause_releases_consumption_before_entering_hitl(monkeypatch, agent):
    """自动暂停先关闭上轮响应再进入等待；关闭等待流也立即收尾。"""
    closed = []
    runnable = RemoteAgent(base_url="http://remote", agent_id="worker")

    async def remote_events():
        try:
            yield RunPausedEvent(
                run_id="remote",
                tools=[ToolExecution(tool_call_id="tool", requires_confirmation=True)],
            )
        finally:
            closed.append("remote")

    async def hitl(**kwargs):
        assert closed == ["remote"]
        try:
            yield SimpleNamespace(event="RemoteAgentHITLHeartbeat")
        finally:
            closed.append("hitl")

    monkeypatch.setattr(runnable, "arun", lambda *args, **kwargs: remote_events())
    monkeypatch.setattr(
        worker_module, "build_remote_runnable", lambda *args, **kwargs: runnable,
    )
    monkeypatch.setattr(worker_module, "handle_remote_hitl", hitl)
    stream = DigitalWorker(agent).arun(
        "task", step_id="step", run_session_id=None, user_id=None,
    )
    try:
        assert (await anext(stream)).event == "RemoteAgentHITLHeartbeat"
        await stream.aclose()
        assert closed == ["remote", "hitl"]
    finally:
        await stream.aclose()


@pytest.mark.asyncio
async def test_hitl_failure_without_prior_events_never_restarts(monkeypatch, agent):
    """远端直接暂停时，HITL 发布失败也不能因尚无普通事件而重启。"""
    attempts = []

    async def events(**kwargs):
        attempts.append("started")
        yield DigitalWorkerPauseSignal(
            remote_run_id="remote", pause_event=None, accumulated_content="",
            runnable=kwargs["runnable"],
        )

    async def hitl(**kwargs):
        raise httpx.ConnectError("HITL publication failed")
        yield

    monkeypatch.setattr(worker_module, "stream_remote_run", events)
    monkeypatch.setattr(worker_module, "handle_remote_hitl", hitl)
    with pytest.raises(httpx.ConnectError, match="HITL publication failed"):
        _ = [item async for item in DigitalWorker(agent).arun(
            "task", step_id="step", run_session_id=None, user_id=None,
        )]
    assert attempts == ["started"]


@pytest.mark.asyncio
async def test_task_cancellation_closes_stream_and_unbinds_child(monkeypatch, agent):
    """真实任务取消穿透公共入口，关闭远端流并清理父子登记。"""
    blocked = asyncio.Event()
    pulling = asyncio.Event()
    closed = []
    registry = SimpleNamespace(
        register_child=AsyncMock(), unregister_child=AsyncMock(),
    )
    runnable = RemoteAgent(base_url="http://remote", agent_id="worker")

    async def events():
        try:
            yield SimpleNamespace(event="RunStarted", run_id="remote")
            pulling.set()
            await blocked.wait()
        finally:
            closed.append("remote")

    monkeypatch.setattr(streaming, "get_cancel_registry", lambda: registry)
    monkeypatch.setattr(runnable, "arun", lambda *args, **kwargs: events())
    monkeypatch.setattr(
        worker_module, "build_remote_runnable", lambda *args, **kwargs: runnable,
    )
    stream = DigitalWorker(agent).arun(
        "task", step_id="step", run_session_id=None, user_id=None,
        parent_run_id="parent-cancel-case",
    )
    try:
        await anext(stream)
        pending = asyncio.create_task(anext(stream))
        await asyncio.wait_for(pulling.wait(), 1)
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending
        assert closed == ["remote"]
        registry.unregister_child.assert_awaited_once_with("parent-cancel-case", "remote")
    finally:
        await stream.aclose()


@pytest.mark.asyncio
async def test_http_error_after_event_never_restarts(monkeypatch, agent):
    """任何事件之后的 HTTP 404 都不重启或切换目标类型。"""
    attempts = []

    async def events(**kwargs):
        attempts.append(kwargs["runnable"])
        yield SimpleNamespace(event="RunStarted", run_id="remote")
        httpx.Response(
            404, request=httpx.Request("POST", "http://remote/agents/worker/runs"),
        ).raise_for_status()

    monkeypatch.setattr(worker_module, "stream_remote_run", events)
    with pytest.raises(httpx.HTTPStatusError):
        _ = [item async for item in DigitalWorker(agent).arun(
            "task", step_id="step", run_session_id=None, user_id=None,
        )]
    assert len(attempts) == 1
