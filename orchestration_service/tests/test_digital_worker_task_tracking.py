"""调用适配层的数字员工追踪与优雅排空契约。"""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

import agents.digital_worker_proxy_agent as proxy_module
import digital_worker.recovery as recovery
import digital_worker.worker as worker_module
import tools.task_tools as tools_module
from digital_worker.types import (
    DigitalWorkerPauseSignal,
    DigitalWorkerTerminalState,
)
from digital_worker.worker import DigitalWorker
from schema.agent_info import AgentInfo
from schema.task import InputPart, TaskContext
from utils.graceful_shutdown import GracefulShutdownManager


@pytest.fixture
def agent():
    """提供无需远程探测的员工配置。"""
    return AgentInfo(
        agent_id="worker", name="worker", endpoint="http://remote/agents/worker",
        version="1", visible_scope=["public"],
    )


@pytest.fixture
def adapter(request, monkeypatch, agent):
    """装配真实调用适配层与排空管理器，仅替换远程执行和结果展示。"""
    route = request.param
    manager = GracefulShutdownManager()
    manager.register_task = AsyncMock(wraps=manager.register_task)
    context = TaskContext(
        trace_id="trace", request_id="request", session_id="session",
        inputs=[InputPart(type="text", text="执行任务")],
    )
    proxy = object.__new__(proxy_module.DigitalWorkerProxyAgent)
    proxy._graceful_shutdown_manager = manager
    proxy._build_direct_terminal_output = lambda **kwargs: kwargs["terminal"]
    toolkit = object.__new__(tools_module.TaskToolkit)
    toolkit._graceful_shutdown_manager = manager
    toolkit._build_terminal_state_result = lambda **kwargs: SimpleNamespace()

    def bind(execution):
        """替换该路径的执行入口，保留真实登记和关闭逻辑。"""
        module = proxy_module if route == "direct" else tools_module
        monkeypatch.setattr(
            module, "DigitalWorker",
            lambda agent_info: SimpleNamespace(arun=execution),
        )

    def open_stream():
        """开始一轮调用，复用各自路径的真实执行与登记逻辑。"""
        if route == "direct":
            return proxy._stream_remote_direct(
                agent_info=agent, instruction="task", task_context=context,
                session_state={"_workflow_run_id": "workflow"},
            )
        return toolkit._run_native_agent_stream(
            agent=agent, node_id="step", instruction="task", task_context=context,
            run_context=SimpleNamespace(
                run_id="parent", session_state={"_workflow_run_id": "workflow"},
            ),
        )

    return manager, open_stream, bind


@pytest.mark.asyncio
@pytest.mark.parametrize("adapter", ["direct", "tool"], indirect=True)
@pytest.mark.parametrize("outcome", ["completed", "error", "closed", "cancelled"])
async def test_tracking_blocks_drain_until_source_is_closed(adapter, outcome):
    """正常、异常、提前关闭和任务取消均先关闭源，再注销并释放排空等待。"""
    manager, open_stream, bind = adapter
    pulling = asyncio.Event()
    closed = []

    async def execution(*args, **kwargs):
        assert "track_remote_task_factory" not in kwargs
        assert manager.running_tasks_snapshot()[0]["session_id"] == "session"
        try:
            yield SimpleNamespace(event="RunContent")
            if outcome == "error":
                raise ValueError("execution failed")
            if outcome == "cancelled":
                pulling.set()
                await asyncio.Event().wait()
            yield DigitalWorkerTerminalState(status="completed")
        finally:
            closed.append(manager.running_task_count())

    bind(execution)
    stream = open_stream()
    manager.begin_draining()
    try:
        await anext(stream)
        assert manager.running_task_count() == 1
        assert not await manager.wait_for_no_running_runs(0.01)
        if outcome == "error":
            with pytest.raises(ValueError, match="execution failed"):
                await anext(stream)
        elif outcome == "closed":
            await stream.aclose()
        elif outcome == "cancelled":
            pending = asyncio.create_task(anext(stream))
            await asyncio.wait_for(pulling.wait(), 1)
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending
        else:
            _ = [item async for item in stream]
        assert closed == [1]
        assert manager.running_task_count() == 0
        assert await manager.wait_for_no_running_runs(0.01)
    finally:
        await stream.aclose()
        await manager.stop_draining_log()


@pytest.mark.asyncio
@pytest.mark.parametrize("adapter", ["direct", "tool"], indirect=True)
async def test_one_registration_covers_retry_and_hitl_wait(adapter, monkeypatch, agent):
    """真实执行链重试及自动人工等待期间持续登记，不随底层流关闭而注销。"""
    manager, open_stream, bind = adapter
    attempts = []
    closed = []
    release = asyncio.Event()
    monkeypatch.setattr(recovery, "DEFAULT_RETRY_ENABLED", True)
    monkeypatch.setattr(recovery, "DEFAULT_MAX_RETRIES", 1)
    monkeypatch.setattr(recovery, "DEFAULT_BACKOFF_BASE_SECONDS", 0)

    async def events(**kwargs):
        attempts.append(manager.running_task_count())
        try:
            if len(attempts) == 1:
                raise httpx.ConnectError("retry")
            yield DigitalWorkerPauseSignal(
                remote_run_id="remote", pause_event=None, accumulated_content="",
                runnable=kwargs["runnable"],
            )
        finally:
            closed.append(manager.running_task_count())

    async def hitl(**kwargs):
        assert closed == [1, 1]
        yield SimpleNamespace(event="RemoteAgentHITLHeartbeat")
        await release.wait()
        yield DigitalWorkerTerminalState(status="completed")

    monkeypatch.setattr(worker_module, "stream_remote_run", events)
    monkeypatch.setattr(worker_module, "handle_remote_hitl", hitl)
    bind(DigitalWorker(agent).arun)
    stream = open_stream()
    try:
        assert (await anext(stream)).event == "RemoteAgentHITLHeartbeat"
        assert attempts == [1, 1]
        manager.register_task.assert_awaited_once()
        assert not await manager.wait_for_no_running_runs(0.01)
        release.set()
        _ = [item async for item in stream]
        assert await manager.wait_for_no_running_runs(0.01)
    finally:
        await stream.aclose()


@pytest.mark.asyncio
async def test_tool_route_registers_parent_session_for_owner_linkage(monkeypatch, agent):
    """编排工具路径用父会话登记，任务条目才能与 run 条目做属主联动剔除。"""
    manager = GracefulShutdownManager()
    toolkit = object.__new__(tools_module.TaskToolkit)
    toolkit._graceful_shutdown_manager = manager
    toolkit._build_terminal_state_result = lambda **kwargs: SimpleNamespace()
    observed: list[tuple[str, str | None]] = []

    async def execution(*args, **kwargs):
        snapshot = manager.running_tasks_snapshot()[0]
        observed.append((snapshot["task_id"], snapshot["session_id"]))
        yield DigitalWorkerTerminalState(status="completed")

    monkeypatch.setattr(
        tools_module, "DigitalWorker",
        lambda agent_info: SimpleNamespace(arun=execution),
    )
    await manager.register_workflow_run(
        run_id="workflow", session_id="session", register_reason="start"
    )
    task_context = TaskContext(
        trace_id="trace", request_id="request", session_id="session:loop",
        inputs=[InputPart(type="text", text="执行任务")],
    )
    stream = toolkit._run_native_agent_stream(
        agent=agent,
        node_id="step",
        instruction="task",
        task_context=task_context,
        run_context=SimpleNamespace(
            run_id="parent",
            session_id="session:loop",
            session_state={"_workflow_run_id": "workflow"},
        ),
    )
    _ = [item async for item in stream]

    assert observed == [("loop-tool:session:step:worker", "session")]
    assert manager.running_task_count() == 0
