"""取消状态矩阵、框架分布式管理器与旧快照写入的契约回归。"""

import asyncio
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from agno.exceptions import RunCancelledException
from agno.run.base import RunStatus
from agno.run.cancellation_management import RedisRunCancellationManager
from agno.run.workflow import WorkflowRunOutput
from agno.session.workflow import WorkflowSession
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from agno.workflow import Step

import agno.run.cancel as cancellation
import utils.workflow_cancellation as coordination
import workflow.orchestration_workflow as workflow_module
from hitl_signal_testkit import FakeRedis
from test_cancel_event_persistence import (
    make_workflow, test_direct_background_sse_terminal_and_replay_match_db as drive_background,
)
import test_cross_pod_workflow_cancellation as cancellation_tests
from utils.cancel_user_context import (
    bind_cancel_session_id, register_cancel_user_context_middleware,
)
from utils.event_stream import get_run_event_stream

pods = cancellation_tests.pods


@pytest.mark.asyncio
async def test_native_cancel_before_registration_and_recursive_cascade(monkeypatch):
    """不同管理器共享 Redis，启动前意图不被登记覆盖，项目与框架子运行均级联。"""
    client = FakeRedis()
    owner = RedisRunCancellationManager(async_redis_client=client)
    endpoint = RedisRunCancellationManager(async_redis_client=client)
    await endpoint.acancel_run("root")
    await owner.aregister_run("root")
    assert await owner.ais_cancelled("root")
    monkeypatch.setattr(cancellation, "_cancellation_manager", owner)
    registry = coordination.get_cancel_registry()
    await registry.register_child("root", "child")
    await registry.register_child("child", "grandchild")
    await owner.aregister_member_run("grandchild", "native")
    await registry.cascade_cancel("root")
    assert await owner.ais_cancelled("native")
    assert await owner.ais_cancelled("grandchild")


@pytest.mark.asyncio
@pytest.mark.parametrize("cancel_pod", ["A", "B", None])
async def test_native_shared_manager_background_sse(tmp_path, monkeypatch, pods, cancel_pod):
    """真实框架管理器下，直连后台流、回放和数据库均保持取消终态。"""
    client = pods.hitl["A"]._get_async_redis()
    pods.managers.update({
        name: RedisRunCancellationManager(async_redis_client=client)
        for name in ("A", "B")
    })
    await drive_background(tmp_path, monkeypatch, pods, cancel_pod)


@pytest.mark.asyncio
async def test_cross_pod_pending_cancel_never_executes_step(tmp_path, monkeypatch, pods):
    """排队期尚无执行流和轮询任务，仍由框架共享管理器感知跨 pod 取消。"""
    import agno.os.event_streams as event_streams
    import agno.run.concurrency as concurrency
    from agno.db.sqlite import SqliteDb
    from agno.os.event_streams.in_memory import InMemoryEventStream
    from agno.os.managers import EventsBuffer, SSESubscriberManager

    monkeypatch.setattr(concurrency, "_configured_limit", 1)
    monkeypatch.setattr(event_streams, "_event_stream", InMemoryEventStream(
        EventsBuffer(), SSESubscriberManager(),
    ))
    client = pods.hitl["A"]._get_async_redis()
    pods.managers.update({
        name: RedisRunCancellationManager(async_redis_client=client)
        for name in ("A", "B")
    })
    db = SqliteDb(db_file=str(tmp_path / "pending.db"))
    owner, endpoint = make_workflow(db, monkeypatch), make_workflow(db, monkeypatch)
    executed = []

    async def step(step_input):
        executed.append(True)
        return "must not execute"

    owner.steps = [Step(name="work", executor=step)]

    async def consume():
        return [frame async for frame in owner.arun(
            "task", run_id="queued", session_id="session", stream=True, background=True,
        )]

    async with concurrency.background_run_slot():
        task = asyncio.create_task(consume())
        try:
            async with asyncio.timeout(3):
                while await get_run_event_stream().get_run_status("queued") != RunStatus.pending:
                    if task.done():
                        await task
                    await asyncio.sleep(0.01)
            token = pods.pod.set("B")
            try:
                with bind_cancel_session_id("session"):
                    await endpoint.acancel_run("queued")
            finally:
                pods.pod.reset(token)
            await asyncio.wait_for(task, timeout=3)
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
    assert not executed
    assert db.get_run("queued").status == RunStatus.cancelled
    assert await get_run_event_stream().get_run_status("queued") == RunStatus.cancelled


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [RunStatus.pending, RunStatus.running, RunStatus.paused])
@pytest.mark.parametrize("synchronous", [False, True])
async def test_cancelled_stale_save_cannot_touch_session(
    tmp_path, monkeypatch, status, synchronous,
):
    """续跑持有旧快照时，取消检查先于会话写入，不得复活运行或回滚会话状态。"""
    workflow = make_workflow(None, monkeypatch)
    workflow.asave_session = AsyncMock()
    workflow.save_session = MagicMock()
    stale = WorkflowRunOutput(run_id="run", session_id="session", status=status)
    session = WorkflowSession(
        session_id="session", session_data={"session_state": {"stale": True}},
    )
    await cancellation.acancel_run("run")
    with pytest.raises(RunCancelledException):
        if synchronous:
            workflow._persist_session_and_run(session, stale)
        else:
            await workflow._apersist_session_and_run(session, stale)
    workflow.asave_session.assert_not_awaited()
    workflow.save_session.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("latest_status", [
    RunStatus.running, RunStatus.pending, RunStatus.completed, RunStatus.error,
])
async def test_stale_paused_cancel_never_closes_resumed_stream(
    tmp_path, monkeypatch, latest_status,
):
    """暂停快照已过期时，原子守卫拒绝更新；取消请求不得发布终态或关闭续跑流。"""
    from agno.db.sqlite import SqliteDb

    db = SqliteDb(db_file=str(tmp_path / "race.db"))
    session = WorkflowSession(
        session_id="session", session_data={"session_state": {"latest": True}},
    )
    db.upsert_session(session)
    workflow = make_workflow(db, monkeypatch)
    stale = WorkflowRunOutput(
        run_id="run", session_id="session", status=RunStatus.paused, events=[],
    )
    latest = deepcopy(stale)
    latest.status = latest_status
    latest.content = "latest content"
    db.upsert_run(latest, session_id="session")
    stream = SimpleNamespace(add_event=AsyncMock())
    monkeypatch.setattr(workflow_module, "get_run_event_stream", lambda: stream)
    await workflow._advance_paused_run_to_cancelled(stale, "run")
    assert db.get_run("run").status == latest_status
    assert db.get_run("run").content == "latest content"
    assert db.get_session("session").session_data == session.session_data
    stream.add_event.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [RunStatus.completed, RunStatus.error, RunStatus.cancelled])
@pytest.mark.parametrize("with_session_id", [False, True])
async def test_terminal_cancel_request_is_noop(
    tmp_path, monkeypatch, status, with_session_id,
):
    """重复或迟到的用户取消不产生通知、不覆盖终态、不释放正在供新轮使用的资源。"""
    from agno.db.sqlite import SqliteDb

    db = SqliteDb(db_file=str(tmp_path / "terminal.db"))
    db.upsert_session(WorkflowSession(session_id="session"))
    run = WorkflowRunOutput(
        run_id="run", session_id="session", status=status, content="answer",
    )
    db.upsert_run(run, session_id="session")
    workflow = make_workflow(db, monkeypatch)
    publish = AsyncMock()
    monkeypatch.setattr(workflow_module, "publish_workflow_cancel_notification", publish)
    app = FastAPI()
    register_cancel_user_context_middleware(app, deferred_workflow_id="wf")

    @app.post("/workflows/wf/runs/run/cancel")
    async def cancel():
        await workflow.acancel_run("run")
        return {}

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(
            "/workflows/wf/runs/run/cancel",
            params={"user_id": "alice", **(
                {"session_id": "session"} if with_session_id else {}
            )},
        )
    assert response.status_code == 200
    assert db.get_run("run").status == status
    assert db.get_run("run").content == "answer"
    publish.assert_not_awaited()
    assert not await cancellation.ais_cancelled("run")


@pytest.mark.asyncio
async def test_continue_cancel_before_executor_is_not_reported_as_error(tmp_path, monkeypatch):
    """取消落在续跑前置保存时，后台驱动仍收口为取消，不把安全点异常转成错误。"""
    from agno.db.sqlite import SqliteDb

    db = SqliteDb(db_file=str(tmp_path / "continue.db"))
    db.upsert_session(WorkflowSession(
        session_id="session", session_data={"session_state": {"latest": True}},
    ))
    run = WorkflowRunOutput(
        run_id="run", session_id="session", status=RunStatus.paused, content="kept",
    )
    db.upsert_run(run, session_id="session")
    workflow = make_workflow(db, monkeypatch)
    workflow.acontinue_run = AsyncMock(side_effect=RunCancelledException("cancelled"))
    publish = AsyncMock(return_value=0)
    workflow._apublish_stream_event = publish
    monkeypatch.setattr("workflow.continue_background_mixin.release_continue_lock", AsyncMock())
    handle = workflow.start_background_continue(
        run_id="run", session_id="session", step_requirements=[],
        continue_lock_owner="test", stream_to_client=False,
    )
    await asyncio.wait_for(handle.task, timeout=3)
    assert db.get_run("run").status == RunStatus.cancelled
    assert db.get_run("run").content == "kept"
    assert [call.args[0].event for call in publish.await_args_list] == ["WorkflowCancelled"]


@pytest.mark.asyncio
async def test_continue_error_cannot_overwrite_concurrent_cancel(tmp_path, monkeypatch):
    """异常兜底持有 running 快照时，最新 cancelled 状态和历史必须胜出。"""
    from agno.db.sqlite import SqliteDb
    from agno.run.agent import RunContentEvent
    from workflow.cancellation_persistence import persist_cancel_request
    from agno.run.workflow import WorkflowCancelledEvent

    db = SqliteDb(db_file=str(tmp_path / "continue-race.db"))
    db.upsert_session(WorkflowSession(session_id="session"))
    stale = WorkflowRunOutput(
        run_id="run", session_id="session", status=RunStatus.running, events=[],
    )
    latest = deepcopy(stale)
    latest.events = [RunContentEvent(run_id="child", content="latest")]
    db.upsert_run(latest, session_id="session")
    workflow = make_workflow(db, monkeypatch)

    async def read_then_cancel(**kwargs):
        await persist_cancel_request(workflow, latest, WorkflowCancelledEvent(run_id="run"))
        return stale

    workflow.aget_run_output = read_then_cancel
    result = await workflow._handle_background_continue_error(
        run_id="run", session_id="session", user_id=None,
    )
    assert result.status == RunStatus.cancelled
    assert result.events[0].content == "latest"
    assert db.get_run("run").status == RunStatus.cancelled
