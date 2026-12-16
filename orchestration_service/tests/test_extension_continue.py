"""续跑恢复复用逻辑调用，所有发送尝试均保持通知与鉴权契约。"""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from agno.agent import RemoteAgent
from agno.models.response import ToolExecution
from agno.run.agent import RunCompletedEvent, RunContentEvent

from digital_worker.hitl import continuation
from digital_worker.types import DigitalWorkerPauseSignal
from extensions import workers
from extensions.worker_runtime import is_notification
from schema.agent_info import AgentInfo


@pytest.mark.asyncio
async def test_continue_reuses_logical_scope_and_delivers_notifications(monkeypatch):
    """首个连接失败不会丢失通知或重建逻辑处理器；两个请求均传递服务令牌。"""
    calls, contexts, sent, closed = [], [], [], []

    class Attempt(workers.WorkerAttempt):
        pending = ()

        async def filter_reply(self, item):
            """通知与远端输出同时产生，但不改变远端控制事实。"""
            if isinstance(item, workers.ReplyText):
                self.pending = (SimpleNamespace(event="CustomEvent", content="during"),)
            return await super().filter_reply(item)

        async def on_request_end(self, outcome):
            """失败尝试也可产生本地事实通知。"""
            self.pending = (SimpleNamespace(event="CustomEvent", content="after"),)

        def take_notifications(self):
            """每次只交付尚未排空的通知。"""
            pending, self.pending = self.pending, ()
            return pending

    class Processor(workers.WorkerProcessor):
        async def open_attempt(self, call):
            """每次真实请求独立创建尝试。"""
            calls.append(call)
            return Attempt()

        async def close(self, error=None):
            """整个恢复过程结束后只关闭一次。"""
            closed.append(True)

    def factory(context):
        """记录逻辑调用只被打开一次。"""
        contexts.append(context)
        return Processor()

    workers.register("notifications", SimpleNamespace(open=factory))
    issuer = SimpleNamespace(
        acquire_signing_key=AsyncMock(return_value=None),
        issue=MagicMock(return_value="service-token"),
    )
    monkeypatch.setattr(continuation, "get_jwt_issuer", lambda: issuer)
    monkeypatch.setattr(continuation, "_resolve_auth_token", lambda *args: "service-token")

    def remote_continue(**kwargs):
        """只在首次建立连接时失败，第二次完成。"""
        sent.append(kwargs)
        if len(sent) == 1:
            raise httpx.ConnectError("connection refused")

        async def events():
            yield RunContentEvent(run_id="remote", content="body")
            yield RunCompletedEvent(run_id="remote", content="body")

        return events()

    runnable = MagicMock(spec=RemoteAgent)
    runnable.acontinue_run = remote_continue
    items = [item async for item in continuation.stream_remote_continue(
        step_id="step",
        agent_info=AgentInfo(
            agent_id="worker", name="worker", version="1", visible_scope=["public"],
            endpoint="http://worker.invalid", need_auth=True,
        ),
        paused_signal=DigitalWorkerPauseSignal("remote", None, "", runnable),
        updated_tool=ToolExecution(tool_name="confirm"),
        continue_session_id="session", user_id="user",
        is_workflow_cancelled=AsyncMock(return_value=False),
        workflow_run_id="root", trusted_workflow_run_id="root",
    )]
    assert len(contexts) == len(closed) == 1
    assert len(calls) == 2 and calls[0].logical_call_id == calls[1].logical_call_id
    assert calls[0].attempt_id != calls[1].attempt_id
    assert [item.content for item in items if is_notification(item)] == [
        "after", "during", "during", "after",
    ]
    assert all(kwargs["auth_token"] == "service-token" for kwargs in sent)


@pytest.mark.asyncio
@pytest.mark.parametrize("error_type", (ValueError, asyncio.CancelledError))
async def test_continue_observer_construction_failure_closes_attempt(
    monkeypatch, error_type,
):
    """观察者构造失败或取消时，未发送的尝试也完成记账并逆序释放。"""
    effects, outcomes, errors = [], [], []
    failure = error_type("observer initialization")

    class Attempt(workers.WorkerAttempt):
        async def before_send(self, instruction):
            """标记尝试已成功打开。"""
            effects.append("opened")
            return instruction

        async def filter_reply(self, item):
            """未发送的尝试也只收尾一次。"""
            if isinstance(item, workers.ReplyEnd):
                effects.append("finished")
            return await super().filter_reply(item)

        async def on_request_end(self, outcome):
            """记录发送前中止的真实错误。"""
            outcomes.append(outcome)

        async def close(self, error=None):
            """先释放尝试资源，再关闭逻辑调用。"""
            effects.append("attempt_closed")
            errors.append(error)

    class Processor(workers.WorkerProcessor):
        async def open_attempt(self, call):
            """创建独立尝试。"""
            return Attempt()

        async def close(self, error=None):
            """最后释放逻辑调用。"""
            effects.append("processor_closed")

    workers.register("cleanup", SimpleNamespace(open=lambda context: Processor()))
    monkeypatch.setattr(continuation, "get_jwt_issuer", lambda: SimpleNamespace(
        acquire_signing_key=AsyncMock(return_value=None),
    ))
    monkeypatch.setattr(continuation, "_resolve_auth_token", lambda *args: "service-token")
    monkeypatch.setattr(continuation, "StreamObservers", MagicMock(side_effect=failure))
    runnable = MagicMock(spec=RemoteAgent)

    with pytest.raises(error_type) as raised:
        [item async for item in continuation.stream_remote_continue(
            step_id="step", agent_info=AgentInfo(
                agent_id="worker", name="worker", version="1", visible_scope=["public"],
                endpoint="http://worker.invalid", need_auth=True,
            ),
            paused_signal=DigitalWorkerPauseSignal("remote", None, "", runnable),
            updated_tool=ToolExecution(tool_name="confirm"),
            continue_session_id="session", user_id="user",
            workflow_run_id="root", trusted_workflow_run_id="root",
            is_workflow_cancelled=AsyncMock(return_value=False),
        )]

    assert raised.value is failure
    assert effects == ["opened", "finished", "attempt_closed", "processor_closed"]
    assert errors == [failure]
    [outcome] = outcomes
    assert not outcome.send_started
    assert outcome.error.kind == error_type.__name__
    runnable.acontinue_run.assert_not_called()
