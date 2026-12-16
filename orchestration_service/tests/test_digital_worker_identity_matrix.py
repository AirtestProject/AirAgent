"""不同调用路径和运行体类型的身份、终态与并发隔离矩阵。"""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from agno.agent import RemoteAgent
from agno.team import RemoteTeam
from agno.workflow import RemoteWorkflow

from streaming_helpers import drive_stream
from digital_worker.events import (
    resolve_executor_run_id_for_workflow_hitl,
    resolve_remote_run_id_for_event,
    resolve_target_event_names,
)
from digital_worker.types import DigitalWorkerTerminalState
from schema.agent_info import AgentInfo


@pytest.mark.parametrize("route", ["direct", "orchestrated"])
@pytest.mark.parametrize("kind", ["agent", "team", "workflow"])
def test_nested_identity_never_overwrites_runnable_run(route, kind):
    """路由不参与身份算法，Team/Workflow 的成员运行标识不得覆盖外层标识。"""
    classes = {"agent": RemoteAgent, "team": RemoteTeam, "workflow": RemoteWorkflow}
    runnable = classes[kind](base_url="http://remote", **{f"{kind}_id": "worker"})
    member = SimpleNamespace(run_id="executor", event="RunPaused")
    result = resolve_remote_run_id_for_event(
        event=member, event_name=member.event, runnable=runnable,
        current_remote_run_id="outer",
    )
    assert result == ("executor" if kind == "agent" else "outer")
    assert resolve_executor_run_id_for_workflow_hitl(
        event=member, event_name=member.event, runnable=runnable,
        original_run_id="executor",
    ) == ("executor" if kind == "workflow" else None)
    assert resolve_target_event_names(runnable)[0] == {
        "agent": "RunCompleted", "team": "TeamRunCompleted", "workflow": "WorkflowCompleted",
    }[kind]


@pytest.mark.parametrize("runnable", [None, object()])
def test_public_event_strategy_keeps_default_agent_boundary(runnable):
    """原 resolver 独立公开入口对空值与兼容对象都按 Agent 策略处理。"""
    assert resolve_target_event_names(runnable) == ("RunCompleted", "RunError")


@pytest.mark.asyncio
async def test_same_worker_concurrent_runs_keep_content_and_identity_separate(monkeypatch):
    """相同员工的两个执行轮次不串身份、内容或终态。"""
    ready = asyncio.Event()
    started = 0
    worker = AgentInfo(
        agent_id="worker", name="worker", endpoint="http://remote",
        version="1", visible_scope=["public"],
    )

    async def consume(run_id):
        async def events():
            nonlocal started
            started += 1
            if started == 2:
                ready.set()
            await ready.wait()
            yield SimpleNamespace(event="RunContent", run_id=run_id, content=run_id)
            await asyncio.sleep(0)
            yield SimpleNamespace(event="RunCompleted", run_id=run_id)
        return [item async for item in drive_stream(
            step_id="step", agent_info=worker,
            runnable=RemoteAgent(base_url="http://remote", agent_id="worker"),
            stream=events(), workflow_run_id=f"workflow-{run_id}",
            is_workflow_cancelled=AsyncMock(return_value=False),
        )]

    results = await asyncio.gather(consume("first"), consume("second"))
    for run_id, items in zip(("first", "second"), results):
        terminal = items[-1]
        assert isinstance(terminal, DigitalWorkerTerminalState)
        assert terminal.remote_run_id == run_id
        assert terminal.accumulated_content == run_id
        assert items[0].run_id == f"step:{run_id}:workflow-{run_id}"
