"""独立内存管理器共享 Redis 时，首跑、续跑和两条数字员工路径的取消契约。"""

import asyncio
from contextvars import ContextVar
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from agno.agent import Agent, RemoteAgent
from agno.models.response import ToolExecution
from agno.run import RunContext
from agno.run.agent import RunContentEvent, RunOutput, RunPausedEvent, RunStartedEvent
from agno.run.base import RunStatus
from agno.run.cancellation_management import InMemoryRunCancellationManager
from agno.run.requirement import RunRequirement
from agno.session.workflow import WorkflowSession
from agno.workflow.step import Step
from agno.workflow.types import HumanReview, WorkflowExecutionInput

import agno.run.cancel as agno_cancel
import agents.digital_worker_proxy_agent as proxy_module
import digital_worker.request_context as request_context
import digital_worker.streaming as streaming
import utils.workflow_cancellation as cancellation
import workflow.orchestration_workflow as workflow_module
from agents.digital_worker_proxy_agent import DigitalWorkerProxyAgent
from digital_worker import DigitalWorker, LOOP_DIRECT_AGENT_INFO_KEY
from digital_worker.hitl import flow
from digital_worker.hitl.registry import HitlRegistry
from digital_worker.types import DigitalWorkerPauseSignal, DigitalWorkerTerminalState
from hitl_signal_testkit import FakeRedis
from schema.agent_info import AgentInfo
from streaming_helpers import drive_stream
from test_workflow_failure_semantics import make_workflow, new_run
from tools.task_tools import TaskToolkit
from utils.cancel_registry import ParentChildRunRegistry


@pytest.fixture
def pods(monkeypatch):
    """仅共享 Redis，隔离两个 pod 的框架和项目内存注册表。"""
    pod = ContextVar("cancellation_test_pod", default="A")
    managers = {name: InMemoryRunCancellationManager() for name in ("A", "B")}
    parents = {name: ParentChildRunRegistry() for name in ("A", "B")}
    registries = {name: HitlRegistry() for name in ("A", "B")}
    redis = FakeRedis()

    class PodManagers:
        def __getattr__(self, name):
            return getattr(managers[pod.get()], name)

    monkeypatch.setattr(agno_cancel, "_cancellation_manager", PodManagers())
    monkeypatch.setattr(HitlRegistry, "_get_async_redis", lambda self: redis)
    for module in (flow, streaming, proxy_module, workflow_module, cancellation):
        monkeypatch.setattr(module, "get_cancel_registry", lambda: parents[pod.get()])
    for module in (flow, workflow_module, cancellation):
        monkeypatch.setattr(module, "get_hitl_registry", lambda: registries[pod.get()])
    issuer = SimpleNamespace(
        acquire_signing_key=AsyncMock(return_value=b"key"),
        issue=lambda *args, **kwargs: "service-token",
    )
    monkeypatch.setattr(request_context, "get_jwt_issuer", lambda: issuer)
    for module in (flow, streaming):
        monkeypatch.setattr(module, "get_jwt_issuer", lambda: issuer)
        monkeypatch.setattr(module, "schedule_remote_cancel", MagicMock())
    monkeypatch.setattr(flow, "_resolve_auth_token", lambda *args: "service-token")
    monkeypatch.setattr(flow, "schedule_remote_cancel_from_snapshot", AsyncMock())
    monkeypatch.setattr(proxy_module, "sync_task_activity", MagicMock())
    monkeypatch.setattr(
        "utils.holiday_calendar.calendar_advance", lambda start, seconds: start + seconds,
    )
    return SimpleNamespace(pod=pod, managers=managers, parents=parents, hitl=registries)


@pytest.mark.asyncio
@pytest.mark.parametrize("continue_run", [False, True])
@pytest.mark.parametrize("route", ["direct", "orchestrated"])
@pytest.mark.parametrize("phase", ["running", "hitl", "hitl_signal"])
async def test_cross_pod_remote_cancel(pods, monkeypatch, route, phase, continue_run):
    """取消终态在交付前同步框架状态，不依赖后台轮询恰好先执行。"""
    run_id = f"test-cross-cancel-{route}-{phase}-{continue_run}"
    agent = AgentInfo(
        agent_id="worker", name="Worker", version="1", endpoint="https://worker.invalid",
        visible_scope=["public"], need_auth=True,
    )
    ready, release = asyncio.Event(), asyncio.Event()
    clock = SimpleNamespace(now=1000.0)
    monkeypatch.setattr(streaming, "monotonic", lambda: clock.now)
    state = {"_workflow_run_id": run_id}
    terminals, tool_texts = [], []
    runnable = RemoteAgent(base_url="https://worker.invalid", agent_id="worker")

    async def worker_stream(self, instruction, **kwargs):
        if phase.startswith("hitl"):
            paused = RunPausedEvent(
                run_id="remote", requirements=[RunRequirement(tool_execution=ToolExecution(
                    tool_call_id="input", tool_name="get_user_input",
                    requires_user_input=True, user_input_schema=[],
                ))],
            )
            stream = flow.handle_remote_hitl(
                step_id="step", agent_info=agent,
                paused_signal=DigitalWorkerPauseSignal(
                    remote_run_id="remote", pause_event=paused,
                    accumulated_content="", runnable=runnable,
                ),
                continue_session_id="session", user_id="user",
                parent_run_id=kwargs["parent_run_id"], workflow_run_id=run_id,
            )
        else:
            async def remote_stream():
                yield RunStartedEvent(run_id="remote")
                ready.set()
                await release.wait()
                yield RunContentEvent(run_id="remote", content="next event")

            stream = drive_stream(
                remote_stream(), step_id="step", agent_info=agent, runnable=runnable,
                parent_run_id=kwargs["parent_run_id"], workflow_run_id=run_id,
                is_workflow_cancelled=pods.hitl["A"].is_workflow_cancelled,
            )
        async for item in stream:
            if isinstance(item, DigitalWorkerTerminalState):
                terminals.append(item.status)
            if getattr(item, "custom_event", "") == "RemoteAgentHITLRequest":
                ready.set()
            yield item

    monkeypatch.setattr(DigitalWorker, "arun", worker_stream)
    loop_agent = Agent(id="loop")
    toolkit = TaskToolkit(agent_store=None)

    async def loop_stream(*args, **kwargs):
        await agno_cancel.aregister_run("loop-child")
        await pods.parents["A"].register_child(run_id, "loop-child")
        context = RunContext(run_id="loop-child", session_id="session", session_state=state)
        async for item in toolkit.task_execute_tool(
            step_id="step", instruction="task", run_context=context,
        ):
            if isinstance(item, str):
                tool_texts.append(item)
            else:
                yield item
        yield RunOutput(run_id="loop-child", status=RunStatus.completed, content="done")

    loop_agent.arun = loop_stream
    if route == "direct":
        state[LOOP_DIRECT_AGENT_INFO_KEY] = agent.to_internal_state()
    else:
        state["_session_agents"] = {"worker": agent.to_internal_state()}
        state["task_toolkit_state"] = {
            "trace_id": run_id, "plan_id": "plan", "plan_steps": [{
                "step_id": "step", "description": "task", "agent_id": "worker",
                "candidate_agent_ids": ["worker"], "status": "pending", "depends_on": [],
            }],
        }
    proxy = DigitalWorkerProxyAgent(loop_agent=loop_agent, agent_store=None)
    workflow = make_workflow(Step(
        name="loop_execute", agent=proxy, max_retries=0,
        human_review=HumanReview(on_error="fail"),
    ))
    response = new_run(run_id, "session")
    context = RunContext(run_id=run_id, session_id="session", session_state=state)
    events = []

    async def owner():
        await agno_cancel.aregister_run(run_id)
        if continue_run:
            response.status = RunStatus.running
            stream = workflow._acontinue_execute_stream(
                session=WorkflowSession(session_id="session"),
                execution_input=WorkflowExecutionInput(input="task"),
                workflow_run_response=response, run_context=context,
                start_step_index=0, stream_events=True,
            )
        else:
            stream = workflow._aexecute_stream(
                session_id="session", user_id="user",
                execution_input=WorkflowExecutionInput(input="task"),
                workflow_run_response=response, run_context=context, stream_events=True,
            )
        async for event in stream:
            events.append(event.event)

    task = asyncio.create_task(owner())
    try:
        await asyncio.wait_for(ready.wait(), timeout=3)
        endpoint = workflow_module.OrchestrationWorkflow.__new__(
            workflow_module.OrchestrationWorkflow,
        )
        endpoint._handle_run_cancelled = AsyncMock()
        if phase == "hitl_signal":
            monkeypatch.setattr(
                pods.hitl["B"], "finalize_cancelled_workflow", AsyncMock(return_value=[]),
            )
        token = pods.pod.set("B")
        try:
            assert not await endpoint.acancel_run(run_id)
        finally:
            pods.pod.reset(token)
        assert not await pods.managers["A"].ais_cancelled(run_id)
        clock.now += 1.0
        release.set()
        await asyncio.wait_for(task, timeout=3)
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    assert response.status == RunStatus.cancelled
    assert terminals == ["cancelled"]
    assert "WorkflowCancelled" in events
    assert not {"StepError", "WorkflowError"} & set(events)
    if route == "orchestrated":
        assert await pods.managers["A"].ais_cancelled("loop-child")
        assert tool_texts[-1].startswith("[已取消]")
    notifier = (
        flow.schedule_remote_cancel if phase.startswith("hitl")
        else streaming.schedule_remote_cancel
    )
    assert notifier.call_args.kwargs["auth_token"] == "service-token"


@pytest.mark.asyncio
@pytest.mark.parametrize("redis_failure", [False, True])
async def test_owner_polling_cancels_silent_execution_and_descendants(
    pods, monkeypatch, redis_failure,
):
    """无数字员工事件时，执行体轮询仍同步取消并递归通知子运行。"""
    run_id = "test-cross-cancel-silent"
    await agno_cancel.aregister_run(run_id)
    await pods.parents["A"].register_child(run_id, "child")
    await pods.parents["A"].register_child("child", "grandchild")
    await agno_cancel.aregister_member_run("grandchild", "native-child")
    ready, release = asyncio.Event(), asyncio.Event()
    if redis_failure:
        original = pods.hitl["A"].is_workflow_cancelled
        failures = [OSError("redis temporarily unavailable")]

        async def read_cancelled(root):
            if failures:
                raise failures.pop()
            return await original(root)

        monkeypatch.setattr(pods.hitl["A"], "is_workflow_cancelled", read_cancelled)

    async def slow_step(step_input):
        ready.set()
        await release.wait()
        return "done"

    workflow = make_workflow(Step(name="silent", executor=slow_step))
    response = new_run(run_id, "session")

    async def owner():
        stream = workflow._aexecute_stream(
            session_id="session", user_id="user", execution_input=WorkflowExecutionInput(),
            workflow_run_response=response,
            run_context=RunContext(run_id=run_id, session_id="session"),
            stream_events=True,
        )
        return [
            event async for event in cancellation.iter_with_workflow_cancellation(stream, run_id)
        ]

    task = asyncio.create_task(owner())
    try:
        await asyncio.wait_for(ready.wait(), timeout=3)
        await pods.hitl["B"].mark_workflow_cancelled(run_id, end_reason="user_cancelled")
        async with asyncio.timeout(3):
            while not await pods.managers["A"].ais_cancelled(run_id):
                await asyncio.sleep(0)
        release.set()
        events = await task
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    await pods.parents["A"].register_child("grandchild", "late-child")
    assert await pods.managers["A"].ais_cancelled("late-child")
    assert await pods.managers["A"].ais_cancelled("native-child")
    assert await pods.parents["A"].get_cancel_source(run_id) == "user_cancelled"
    assert response.status == RunStatus.cancelled
    assert any(event.event == "WorkflowCancelled" for event in events)
    assert not any(task.get_name() == f"workflow-cancel:{run_id}" for task in asyncio.all_tasks())


@pytest.mark.asyncio
@pytest.mark.parametrize("exit_kind", ["close", "error", "WorkflowCompleted", "WorkflowPaused"])
async def test_watcher_lifecycle_preserves_stream_semantics(pods, exit_kind):
    """提前关闭、异常与终态均回收轮询任务，且不吞掉原异常。"""
    closed = asyncio.Event()
    run_id = f"test-cancel-lifecycle-{exit_kind}"

    async def source():
        try:
            yield SimpleNamespace(event="WorkflowCompleted", run_id="remote-child")
            if exit_kind == "error":
                raise ValueError("original failure")
            yield SimpleNamespace(event=exit_kind, run_id=run_id)
        finally:
            closed.set()

    stream = cancellation.iter_with_workflow_cancellation(source(), run_id)
    await anext(stream)
    assert any(task.get_name() == f"workflow-cancel:{run_id}" for task in asyncio.all_tasks())
    if exit_kind == "close":
        await stream.aclose()
    elif exit_kind == "error":
        with pytest.raises(ValueError, match="original failure"):
            await anext(stream)
    else:
        await anext(stream)
        assert not any(
            task.get_name() == f"workflow-cancel:{run_id}" for task in asyncio.all_tasks()
        )
        await stream.aclose()
    assert closed.is_set()
    assert not any(task.get_name() == f"workflow-cancel:{run_id}" for task in asyncio.all_tasks())
