"""真实发送链组合多个通用员工扩展，覆盖空装配和鉴权传递。"""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from agno.agent import RemoteAgent
from agno.run.agent import (
    RunCompletedEvent, RunContentEvent, RunStartedEvent,
)

from digital_worker import request_context, streaming
from digital_worker.types import DigitalWorkerTerminalState
from extensions import workers
from schema.agent_info import AgentInfo


@pytest.mark.asyncio
@pytest.mark.parametrize("count", (0, 1, 2, 3))
@pytest.mark.parametrize("snapshot_only", (False, True))
async def test_remote_run_composes_independent_extensions(monkeypatch, count, snapshot_only):
    """实际发送依次加工，所有正文出口使用相同结果，尝试和调用均逆序关闭。"""
    sent, closed, outcomes, original = [], [], [], []

    class Attempt(workers.WorkerAttempt):
        def __init__(self, index):
            """本次尝试的身份不与其他扩展共享。"""
            self.index = index

        async def before_send(self, instruction):
            """按声明顺序修改发送文本。"""
            return instruction + str(self.index)

        async def filter_reply(self, item):
            """两个独立扩展依次执行替换和大写处理。"""
            if isinstance(item, workers.ReplyText):
                text = (
                    item.text.replace("raw", "safe") if self.index == 0 else item.text.upper()
                )
                if self.index == 2 and item.kind == "completed":
                    text += " tail"
                return workers.ReplyResult(text=text)
            if isinstance(item, workers.ReplyEnd) and item.kind == "terminal" and self.index == 2:
                return workers.ReplyResult(released=" tail")
            return await super().filter_reply(item)

        async def close(self, error=None):
            """记录实际流退出后的清理次序。"""
            closed.append(self.index)

        async def on_request_end(self, outcome):
            """最终结果包含所有尾部，并优先采用完成稿。"""
            outcomes.append(outcome)

    class Processor(workers.WorkerProcessor):
        def __init__(self, index):
            """保存本扩展的配置。"""
            self.index = index

        async def open_attempt(self, call):
            """创建真实发送尝试。"""
            return Attempt(self.index)

    for index in range(count):
        workers.register(str(index), SimpleNamespace(
            open=lambda context, index=index: Processor(index),
        ))

    async def remote_run(instruction, **kwargs):
        """只替换远端 HTTP，保留真实发送与事件消费路径。"""
        sent.append((instruction, kwargs))
        original.append(RunStartedEvent(run_id="remote"))
        if not snapshot_only:
            original.append(RunContentEvent(run_id="remote", content="raw output"))
        original.append(RunCompletedEvent(run_id="remote", content="raw output"))
        for event in original:
            yield event

    issuer = SimpleNamespace(
        acquire_signing_key=AsyncMock(return_value=None),
        issue=MagicMock(return_value="worker-token"),
    )
    monkeypatch.setattr(streaming, "get_jwt_issuer", lambda: issuer)
    monkeypatch.setattr(request_context, "get_jwt_issuer", lambda: issuer)
    monkeypatch.setattr(streaming, "_background_enabled", AsyncMock(return_value=False))
    runnable = MagicMock(spec=RemoteAgent)
    runnable.arun = remote_run
    items = [item async for item in streaming.stream_remote_run(
        step_id="step", agent_info=AgentInfo(
            agent_id="worker", name="worker", version="1", visible_scope=["public"],
            endpoint="http://worker.invalid", need_auth=True,
        ),
        instruction="input", runnable=runnable,
        run_session_id="session", user_id="user", workflow_run_id="root",
        is_workflow_cancelled=AsyncMock(return_value=False),
    )]
    assert sent[0][0] == "input" + "".join(str(index) for index in reversed(range(count)))
    assert sent[0][1]["auth_token"] == "worker-token"
    if count == 0:
        assert len(items) == len(original) + 1
        assert all(item is event for item, event in zip(items[:-1], original, strict=True))
    terminal = next(item for item in items if isinstance(item, DigitalWorkerTerminalState))
    expected = ("raw output", "safe output", "SAFE OUTPUT", "SAFE OUTPUT tail")[count]
    assert terminal.status == "completed"
    assert terminal.last_event.content == expected
    assert terminal.accumulated_content == (
        (" tail" if count == 3 else "") if snapshot_only else expected
    )
    assert all(outcome.has_output and outcome.output == expected for outcome in outcomes)
    assert all(
        item.run_id == "step:remote:root" for item in items
        if isinstance(item, RunContentEvent)
    )
    assert closed == list(reversed(range(count)))
