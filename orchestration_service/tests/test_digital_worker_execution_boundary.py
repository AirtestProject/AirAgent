"""DigitalWorker 公共执行边界：异常传播、HITL 轮次、关闭语义与启动重试。"""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from agno.run.agent import RunStartedEvent

import digital_worker.worker as worker_module
from digital_worker.types import DigitalWorkerPauseSignal, DigitalWorkerTerminalState
from digital_worker.worker import DigitalWorker
from schema.agent_info import AgentInfo
from schema.task_events import RemoteAgentHITLRequestEvent, RemoteAgentHITLResumedEvent


@pytest.fixture
def worker(monkeypatch):
    """隔离网络解析，仍通过真实公共入口准备输入与驱动恢复。"""
    monkeypatch.setattr(worker_module, "resolve_remote_target", AsyncMock(return_value=object()))
    monkeypatch.setattr(worker_module, "build_remote_runnable", lambda *args, **kwargs: object())
    return DigitalWorker(AgentInfo(
        agent_id="worker", name="员工", endpoint="http://remote/agents/worker",
        version="1", visible_scope=["public"],
    ))


def run(worker, **kwargs):
    """以可信顶层归属建立未消费的生成器。"""
    return worker.arun(
        "task", step_id=kwargs.pop("step_id", "step"), run_session_id="session",
        user_id="user", workflow_run_id=kwargs.pop("workflow_run_id", "workflow"), **kwargs,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["prepare", "timeout", "resolve", "auth"])
async def test_preparation_and_unhandled_failures_preserve_exception(monkeypatch, worker, stage):
    """首次消费后准备、解析或鉴权失败都传播原异常对象。"""
    failure = ValueError(stage)

    def fail(*args, **kwargs):
        raise failure

    async def source(**kwargs):
        raise failure
        yield

    if stage == "prepare":
        monkeypatch.setattr(worker_module, "prepare_execution_input", fail)
    elif stage == "timeout":
        monkeypatch.setattr(worker_module, "resolve_execution_timeout", fail)
    elif stage == "resolve":
        monkeypatch.setattr(worker_module, "resolve_remote_target", AsyncMock(side_effect=failure))
    else:
        monkeypatch.setattr(worker_module, "stream_remote_run", source)
    with pytest.raises(ValueError) as caught:
        await anext(run(worker))
    assert caught.value is failure


@pytest.mark.asyncio
async def test_multiple_hitl_rounds_and_direct_terminal(monkeypatch, worker):
    """已建立请求才暂停，恢复事实才续跑，多轮之后可直接终结。"""
    async def source(**kwargs):
        yield DigitalWorkerPauseSignal("remote", None, "", SimpleNamespace(timeout=None))

    async def hitl(**kwargs):
        for identifier in ("first", "second"):
            yield RemoteAgentHITLRequestEvent(hitl_id=identifier, remote_run_id="remote")
            yield RemoteAgentHITLResumedEvent(hitl_id=identifier)
        yield DigitalWorkerTerminalState(status="completed", remote_run_id="remote")

    monkeypatch.setattr(worker_module, "stream_remote_run", source)
    monkeypatch.setattr(worker_module, "handle_remote_hitl", hitl)
    stream = run(worker)
    assert (await anext(stream)).hitl_id == "first"
    assert [item async for item in stream][-1].status == "completed"


@pytest.mark.asyncio
@pytest.mark.parametrize("cancel_task", [False, True])
async def test_close_and_task_cancellation_close_underlying_stream(
    monkeypatch, worker, cancel_task,
):
    """提前关闭和任务取消均关闭底层流，不合成成功或业务取消。"""
    closed = []
    waiting = asyncio.Event()

    async def source(**kwargs):
        try:
            yield RunStartedEvent(run_id="remote")
            waiting.set()
            await asyncio.Event().wait()
        finally:
            closed.append(True)

    monkeypatch.setattr(worker_module, "stream_remote_run", source)
    stream = run(worker)
    await anext(stream)
    if cancel_task:
        task = asyncio.create_task(anext(stream))
        await waiting.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    await stream.aclose()
    assert closed == [True]


@pytest.mark.asyncio
async def test_startup_retries_until_success(monkeypatch, worker):
    """首次启动重试在成功前不终结，耗尽前不产生中间终态。"""
    attempts = []
    monkeypatch.setattr("digital_worker.recovery.DEFAULT_BACKOFF_BASE_SECONDS", 0)

    async def source(**kwargs):
        attempts.append(True)
        if len(attempts) < 3:
            raise httpx.ConnectError("connect")
        yield DigitalWorkerTerminalState(status="completed", remote_run_id="remote")

    monkeypatch.setattr(worker_module, "stream_remote_run", source)
    assert [item async for item in run(worker)][-1].status == "completed"
    assert len(attempts) == 3
