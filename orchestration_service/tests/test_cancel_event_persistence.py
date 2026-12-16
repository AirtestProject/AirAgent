"""真实数据库下取消请求旧快照与 owner 完整事件的持久化回归。"""

import asyncio
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from agno.agent import Agent
from agno.db.sqlite import SqliteDb
from agno.run import RunContext
from agno.run.agent import RunContentEvent, RunOutput, RunStartedEvent
from agno.run.base import RunStatus
from agno.run.workflow import WorkflowRunOutput
from agno.session.workflow import WorkflowSession
from agno.workflow import Step, Workflow
from agno.workflow.types import HumanReview, WorkflowExecutionInput
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

import agno.run.cancel as cancellation
import workflow.orchestration_workflow as workflow_module
from test_cross_pod_workflow_cancellation import pods
from utils.cancel_user_context import (
    RunCancelledNotifyEvent,
    bind_cancel_reason, bind_cancel_session_id, pop_pending_cancel_notify_event,
    register_cancel_user_context_middleware,
)


def make_workflow(db, monkeypatch):
    """保留真实执行与存储链，仅隔离计费和后台唤醒等外部副作用。"""
    workflow = workflow_module.OrchestrationWorkflow.__new__(
        workflow_module.OrchestrationWorkflow,
    )
    Workflow.__init__(workflow, id="wf", name="wf", db=db, store_events=True)
    workflow._loop_bookkeepings_by_session = {}
    workflow._continue_session_states_by_run = {}
    workflow._loop_main_agent_hitl_trackers_by_session = {}
    workflow._loop_orchestration_agent = None
    workflow._digital_worker_proxy_agent = None
    for method in (
        "_aregister_workflow_run", "_aunregister_workflow_run", "_aunregister_and_maybe_wakeup",
        "_cleanup_on_completion", "_amaybe_wakeup_in_run_tail",
        "_finalize_memory_feedback_for_cancel",
    ):
        setattr(workflow, method, AsyncMock())
    workflow._make_post_run_hook = lambda **kwargs: None
    workflow._pop_loop_activity_tracker = lambda session_id: None
    monkeypatch.setattr(workflow_module, "sync_task_activity", MagicMock())
    monkeypatch.setattr(workflow_module, "try_summarize_token_cost", AsyncMock())
    return workflow


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "latest_status", [RunStatus.running, RunStatus.cancelled, RunStatus.completed],
)
async def test_cancel_old_snapshot_never_overwrites_latest_history(
    tmp_path, monkeypatch, latest_status,
):
    """取消请求持有空历史旧快照，最新事件、元数据和已完成终态均不能被回滚。"""
    db = SqliteDb(db_file=str(tmp_path / "race.db"))
    db.upsert_session(WorkflowSession(session_id="session"))
    workflow = make_workflow(db, monkeypatch)
    stale = WorkflowRunOutput(
        run_id="run", session_id="session", status=RunStatus.running, events=[],
    )
    latest = deepcopy(stale)
    latest.status = latest_status
    latest.events = [RunStartedEvent(run_id="remote"), RunContentEvent(
        run_id="remote", content="already generated",
    )]
    latest.metadata = {"latest": "retained"}
    latest.content = "partial answer"
    db.upsert_run(latest, session_id="session")
    with bind_cancel_reason("user cancelled", source="user_cancelled"):
        await workflow._advance_paused_run_to_cancelled(stale, "run")
    saved = db.get_run("run")
    assert saved.metadata == latest.metadata
    assert saved.content == "partial answer"
    assert [event.event for event in saved.events[:2]] == ["RunStarted", "RunContent"]
    assert saved.status == latest_status
    assert len(saved.events) == 2


@pytest.mark.asyncio
async def test_failed_cancel_write_does_not_emit_terminal_or_consume_notify(
    tmp_path, monkeypatch,
):
    """写库失败必须保留通知以便重试，且不能先发终态让订阅者失去历史。"""
    import workflow.cancellation_persistence as persistence
    import utils.cancel_user_context as context

    db = SqliteDb(db_file=str(tmp_path / "failure.db"))
    workflow = make_workflow(db, monkeypatch)
    run = WorkflowRunOutput(
        run_id="run", session_id="session", status=RunStatus.paused, events=[],
    )
    pending = context.RunCancelledNotifyEvent(run_id="run", user_id="alice")
    monkeypatch.setitem(context._PENDING_CANCEL_NOTIFY, "run", pending)
    monkeypatch.setattr(
        persistence, "afinalize_workflow_run", AsyncMock(side_effect=OSError("unavailable")),
    )
    stream = SimpleNamespace(add_event=AsyncMock())
    monkeypatch.setattr(workflow_module, "get_run_event_stream", lambda: stream)
    await workflow._advance_paused_run_to_cancelled(run, "run")
    assert run.status == RunStatus.paused
    assert context.get_pending_cancel_notify_event("run") is pending
    stream.add_event.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("status,source", [
    (RunStatus.paused, "user_cancelled"),
    (RunStatus.running, "owner_lost"),
    (RunStatus.running, "hitl_timeout"),
])
async def test_no_owner_cancel_persists_before_closing_stream(
    tmp_path, monkeypatch, status, source,
):
    """真正暂停或 reaper 兜底即使没有 owner，也保留历史并先写库再发终态。"""
    db = SqliteDb(db_file=str(tmp_path / "no-owner.db"))
    db.upsert_session(WorkflowSession(session_id="session"))
    workflow = make_workflow(db, monkeypatch)
    run = WorkflowRunOutput(
        run_id="run", session_id="session", status=status,
        events=[
            RunContentEvent(run_id="remote", content="history"),
            RunCancelledNotifyEvent(run_id="run", user_id="alice"),
        ],
    )
    db.upsert_run(run, session_id="session")
    add_event = AsyncMock()

    async def complete(run_id, status):
        saved = db.get_run(run_id)
        assert saved.status == RunStatus.cancelled
        assert saved.events[0].content == "history"
        assert saved.events[-1].event == "WorkflowCancelled"
        assert sum(
            getattr(event, "custom_event", None) == "RunCancelled"
            for event in saved.events
        ) == 1

    monkeypatch.setattr(workflow_module, "get_run_event_stream", lambda: SimpleNamespace(
        add_event=add_event,
    ))
    completed = AsyncMock(side_effect=complete)
    monkeypatch.setattr(workflow_module, "acomplete_run", completed)
    with bind_cancel_reason("cancelled", source=source):
        await workflow._advance_paused_run_to_cancelled(run, "run")
        await workflow._advance_paused_run_to_cancelled(run, "run")
    add_event.assert_awaited_once()
    completed.assert_awaited_once_with("run", RunStatus.cancelled)


@pytest.mark.asyncio
@pytest.mark.parametrize("continue_run", [False, True])
@pytest.mark.parametrize("cancel_pod", ["A", "B"])
async def test_owner_history_and_terminal_events_saved_before_publish(
    tmp_path, monkeypatch, pods, continue_run, cancel_pod,
):
    """同进程和跨 pod 的首跑、续跑均保存完整历史，取消请求不得提前关闭 SSE。"""
    import agno.os.event_streams as event_streams
    from agno.os.event_streams.in_memory import InMemoryEventStream
    from agno.os.managers import EventsBuffer, SSESubscriberManager

    monkeypatch.setattr(
        event_streams, "_event_stream",
        InMemoryEventStream(EventsBuffer(), SSESubscriberManager()),
    )
    db = SqliteDb(db_file=str(tmp_path / "owner.db"))
    owner = make_workflow(db, monkeypatch)
    endpoint = make_workflow(db, monkeypatch)
    ready, release = asyncio.Event(), asyncio.Event()
    agent = Agent(id="scripted-direct-proxy")

    async def agent_stream(*args, **kwargs):
        yield RunStartedEvent(run_id="remote")
        yield RunContentEvent(run_id="remote", content="visible before cancel")
        ready.set()
        await release.wait()
        yield RunOutput(run_id="remote", content="partial", status=RunStatus.cancelled)

    agent.arun = agent_stream
    owner.steps = [Step(
        name="direct", agent=agent, max_retries=0, human_review=HumanReview(on_error="fail"),
    )]
    response = WorkflowRunOutput(
        run_id="run", session_id="session", status=RunStatus.running, events=[],
    )
    db.upsert_session(WorkflowSession(session_id="session"))
    db.upsert_run(response, session_id="session")
    state = RunContext(run_id="run", session_id="session", session_state={})
    terminals = []
    completed = AsyncMock()
    monkeypatch.setattr(workflow_module, "acomplete_run", completed)

    async def execute():
        await cancellation.aregister_run("run")
        if continue_run:
            stream = owner._acontinue_execute_stream(
                session=WorkflowSession(session_id="session"),
                execution_input=WorkflowExecutionInput(input="task"),
                workflow_run_response=response, run_context=state,
                start_step_index=0, stream_events=True,
            )
        else:
            stream = owner._aexecute_stream(
                session_id="session", user_id=None,
                execution_input=WorkflowExecutionInput(input="task"),
                workflow_run_response=response, run_context=state, stream_events=True,
            )
        async for event in stream:
            if event.event in {"WorkflowCancelled", "WorkflowCompleted"}:
                saved = db.get_run("run")
                assert saved.status == RunStatus.cancelled
                assert any(item.event == event.event for item in saved.events)
                assert any(getattr(item, "content", None) == "visible before cancel"
                           for item in saved.events)
                terminals.append(event.event)

    task = asyncio.create_task(execute())
    try:
        await asyncio.wait_for(ready.wait(), timeout=3)
        with bind_cancel_session_id("session"), bind_cancel_reason(
            "cancelled", source="user_cancelled",
        ):
            token = pods.pod.set(cancel_pod)
            try:
                app = FastAPI()
                register_cancel_user_context_middleware(app, deferred_workflow_id="wf")

                @app.post("/workflows/wf/runs/run/cancel")
                async def cancel():
                    await endpoint.acancel_run("run")
                    return {}

                async with AsyncClient(
                    transport=ASGITransport(app=app), base_url="http://test",
                ) as client:
                    result = await client.post(
                        "/workflows/wf/runs/run/cancel",
                        params={"session_id": "session", "user_id": "alice"},
                    )
                assert result.status_code == 200
                pop_pending_cancel_notify_event("run")
            finally:
                pods.pod.reset(token)
        assert not task.done()
        completed.assert_not_awaited()
        if cancel_pod == "B":
            async with asyncio.timeout(3):
                while not await pods.managers["A"].ais_cancelled("run"):
                    await asyncio.sleep(0.01)
        release.set()
        await asyncio.wait_for(task, timeout=3)
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    assert "WorkflowCancelled" in terminals
    assert "WorkflowCompleted" not in terminals
    assert not any(event.event == "WorkflowCompleted" for event in response.events)
    saved = db.get_run("run")
    assert saved.status == RunStatus.cancelled
    assert not any(event.event == "WorkflowCompleted" for event in saved.events)
    notifications = [
        event for event in saved.events
        if getattr(event, "custom_event", None) == "RunCancelled"
    ]
    assert len(notifications) == 1
    assert notifications[0].__dict__["user_id"] == "alice"
    if not continue_run:
        assert all(call.args[1] == RunStatus.cancelled for call in completed.await_args_list)


@pytest.mark.asyncio
@pytest.mark.parametrize("cancel_pod", ["A", "B", None])
async def test_direct_background_sse_terminal_and_replay_match_db(
    tmp_path, monkeypatch, pods, cancel_pod,
):
    """真实后台 SSE、直连代理、事件流回放及数据库必须对同一运行给出一致终态。"""
    import json
    import agno.os.event_streams as event_streams
    from agno.os.event_streams.in_memory import InMemoryEventStream
    from agno.os.managers import EventsBuffer, SSESubscriberManager

    from agents.digital_worker_proxy_agent import DigitalWorkerProxyAgent
    from digital_worker import DigitalWorker, LOOP_DIRECT_AGENT_INFO_KEY
    from digital_worker.types import DigitalWorkerTerminalState
    from schema.agent_info import AgentInfo

    stream = InMemoryEventStream(EventsBuffer(), SSESubscriberManager())
    monkeypatch.setattr(event_streams, "_event_stream", stream)
    db = SqliteDb(db_file=str(tmp_path / "background.db"))
    owner = make_workflow(db, monkeypatch)
    endpoint = make_workflow(db, monkeypatch)
    proxy = DigitalWorkerProxyAgent(loop_agent=Agent(id="loop"), agent_store=None)
    owner._digital_worker_proxy_agent = proxy
    owner.steps = [Step(
        name="loop_execute", agent=proxy, max_retries=0,
        human_review=HumanReview(on_error="fail"),
    )]
    ready, release = asyncio.Event(), asyncio.Event()
    run_id = f"background-{cancel_pod}"
    agent = AgentInfo(
        agent_id="worker", name="Worker", endpoint="https://worker.invalid",
        version="1", visible_scope=["public"],
    )

    async def worker_stream(self, instruction, **kwargs):
        yield RunStartedEvent(run_id="remote")
        yield RunContentEvent(run_id="remote", content="background content")
        ready.set()
        await release.wait()
        yield DigitalWorkerTerminalState(
            status="cancelled" if cancel_pod else "completed", remote_run_id="remote",
            accumulated_content="background content",
        )

    monkeypatch.setattr(DigitalWorker, "arun", worker_stream)

    async def consume_sse():
        return [frame async for frame in owner.arun(
            "task", run_id=run_id, session_id="session",
            session_state={
                "_workflow_run_id": run_id,
                LOOP_DIRECT_AGENT_INFO_KEY: agent.to_internal_state(),
            },
            stream=True, background=True,
        )]

    task = asyncio.create_task(consume_sse())
    try:
        await asyncio.wait_for(ready.wait(), timeout=5)
        if cancel_pod:
            token = pods.pod.set(cancel_pod)
            try:
                with bind_cancel_session_id("session"):
                    await endpoint.acancel_run(run_id)
            finally:
                pods.pod.reset(token)
            async with asyncio.timeout(3):
                while not await pods.managers["A"].ais_cancelled(run_id):
                    await asyncio.sleep(0.01)
        release.set()
        frames = await asyncio.wait_for(task, timeout=5)
    finally:
        release.set()
        if not task.done():
            await asyncio.wait_for(task, timeout=5)
    payloads = [
        json.loads(line.removeprefix("data: "))
        for frame in frames for line in frame.splitlines() if line.startswith("data: ")
    ]
    names = [payload["event"] for payload in payloads]
    saved = db.get_run(run_id)
    replayed = [event.event for _, event in await stream.replay(run_id)]
    expected = RunStatus.cancelled if cancel_pod else RunStatus.completed
    assert saved.status == expected
    assert await stream.get_run_status(run_id) == expected
    if cancel_pod:
        assert names[-1] == "WorkflowCancelled"
        assert "WorkflowCompleted" not in names
        assert "WorkflowCompleted" not in replayed
        assert all(event.event != "WorkflowCompleted" for event in saved.events)
    else:
        assert names[-1] == "WorkflowCompleted"
        assert "WorkflowCancelled" not in names
        assert "WorkflowCompleted" in replayed
