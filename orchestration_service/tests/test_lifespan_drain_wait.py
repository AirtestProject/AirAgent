# coding=utf-8
"""lifespan 排空等待切换的回归测试。

覆盖 drain-inflight-runs 变更在 lifespan 一侧的接线：

- shutdown 调用 ``wait_for_no_running_runs``（取代 ``wait_for_no_running_tasks``），
  参数为配置的排空上限；
- 排空等待超时（返回 False）时流程正常结束，不抛异常、不中断收尾步骤；
- 顺序仍是"进入 draining → 停调度器/reaper → 等待排空 → 停周期日志"；
- tracer 只在最后异步关闭一次（经 ``asyncio.to_thread`` 离开事件循环线程）。
"""

from __future__ import annotations

import asyncio
import threading
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from agno.db.base import SessionType
from agno.db.sqlite import SqliteDb
from agno.os import AgentOS
from agno.run.base import RunStatus
from agno.run.workflow import WorkflowRunOutput
from agno.session.workflow import WorkflowSession
from fastapi import FastAPI
from sqlalchemy import create_engine
from sqlalchemy.pool import StaticPool

import lifespan as lifespan_module
import digital_worker.hitl.reaper as hitl_reaper_module
from lifespan import create_agent_sync_lifespan, install_agent_sync_lifespan
from utils.graceful_shutdown import GracefulShutdownManager


class _ShutdownManagerStub:
    """记录排空调用的管理器替身。"""

    def __init__(self, *, drain_ok: bool) -> None:
        self.enabled = True
        self.drain_ok = drain_ok
        self.events: list[tuple[str, float | None]] = []

    def begin_running(self) -> None:
        self.events.append(("running", None))

    def begin_draining(self) -> None:
        self.events.append(("draining", None))

    async def wait_for_no_running_runs(self, timeout: float | None) -> bool:
        self.events.append(("wait_runs", timeout))
        return self.drain_ok

    async def wait_for_no_running_tasks(self, timeout: float | None) -> bool:
        # 旧入口：切换后不应再被 lifespan 调用（留桩以便断言）。
        self.events.append(("wait_tasks", timeout))
        return True

    async def stop_draining_log(self) -> None:
        self.events.append(("stop_log", None))


class _SchedulerStub:
    """Agent 同步调度器替身。"""

    def __init__(self) -> None:
        self.started = False
        self.stopped = False

    def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.stopped = True


def _patch_startup_dependencies(monkeypatch: pytest.MonkeyPatch) -> None:
    """屏蔽启动阶段的 HITL reaper。"""

    monkeypatch.setattr(
        hitl_reaper_module, "start_hitl_reaper", lambda **kwargs: None
    )


@pytest.mark.asyncio
async def test_shutdown_waits_for_runs_and_tasks(monkeypatch):
    """shutdown 改调 ``wait_for_no_running_runs``，并按顺序完成收尾。"""
    _patch_startup_dependencies(monkeypatch)
    manager = _ShutdownManagerStub(drain_ok=True)
    scheduler = _SchedulerStub()

    async def _cancel(run_id: str) -> None:
        return None

    lifespan = create_agent_sync_lifespan(
        shutdown_manager=manager,
        agent_sync_scheduler=scheduler,
        cancel_workflow_fn=_cancel,
        tracer_provider=None,
        graceful_shutdown_timeout_seconds=82800.0,
    )

    async with lifespan(FastAPI()):
        assert manager.events == [("running", None)]
        assert scheduler.started is True

    assert [name for name, _ in manager.events] == [
        "running",
        "draining",
        "wait_runs",
        "stop_log",
    ]
    assert manager.events[2][1] == 82800.0
    assert scheduler.stopped is True


@pytest.mark.asyncio
async def test_shutdown_timeout_exits_normally(monkeypatch):
    """排空等待超时（False）不抛异常：记录超时后正常退出。"""
    _patch_startup_dependencies(monkeypatch)
    manager = _ShutdownManagerStub(drain_ok=False)
    scheduler = _SchedulerStub()

    async def _cancel(run_id: str) -> None:
        return None

    lifespan = create_agent_sync_lifespan(
        shutdown_manager=manager,
        agent_sync_scheduler=scheduler,
        cancel_workflow_fn=_cancel,
        tracer_provider=None,
        graceful_shutdown_timeout_seconds=1.0,
    )

    async with lifespan(FastAPI()):
        pass

    assert manager.events[-1] == ("stop_log", None)
    assert ("wait_runs", 1.0) in manager.events


def test_lifespan_module_exposes_factory():
    """门面函数仍导出（调用方未变更）。"""
    assert callable(lifespan_module.create_agent_sync_lifespan)


@pytest.mark.asyncio
async def test_extensions_start_in_order_and_stop_before_framework(monkeypatch):
    """扩展正序启动、逆序停止；单个停止失败不妨碍其余清理和框架退出。"""
    from extensions import lifecycle

    _patch_startup_dependencies(monkeypatch)
    manager = _ShutdownManagerStub(drain_ok=True)
    events = manager.events

    def record(name):
        """将各层时刻记录到同一序列。"""
        events.append((name, None))

    async def reaper():
        """记录后台任务确实完成取消。"""
        try:
            await asyncio.Event().wait()
        finally:
            record("reaper_stopped")

    task = asyncio.create_task(reaper())
    monkeypatch.setattr(hitl_reaper_module, "start_hitl_reaper", lambda **kwargs: task)
    monkeypatch.setattr(
        lifespan_module, "close_digital_worker_http_clients",
        AsyncMock(side_effect=lambda: record("clients_closed")),
    )

    async def broken_shutdown():
        """模拟一个扩展退出失败。"""
        record("second_stopped")
        raise RuntimeError("shutdown failed")

    for name in ("first", "second"):
        lifecycle.register(name, SimpleNamespace(
            on_startup=AsyncMock(
                side_effect=lambda name=name: record(f"{name}_started"),
            ),
            on_shutdown=(
                broken_shutdown if name == "second"
                else AsyncMock(side_effect=lambda: record("first_stopped"))
            ),
        ))

    @asynccontextmanager
    async def framework(app):
        """框架资源在业务生命周期外层保持可用。"""
        record("framework_started")
        yield
        record("framework_stopped")

    app = FastAPI(lifespan=framework)
    install_agent_sync_lifespan(app, create_agent_sync_lifespan(
        shutdown_manager=manager,
        agent_sync_scheduler=SimpleNamespace(
            start=lambda: record("scheduler_started"),
            stop=AsyncMock(side_effect=lambda: record("scheduler_stopped")),
        ),
        cancel_workflow_fn=None, tracer_provider=None,
        graceful_shutdown_timeout_seconds=1,
    ))
    async with app.router.lifespan_context(app):
        await asyncio.sleep(0)
        record("serving")
        with pytest.raises(RuntimeError, match="运行期禁止"):
            lifecycle.register("late", SimpleNamespace(on_shutdown=AsyncMock()))
    assert task.cancelled()
    assert [name for name, _ in events] == [
        "framework_started", "running", "scheduler_started",
        "first_started", "second_started", "serving", "draining",
        "scheduler_stopped", "reaper_stopped", "second_stopped", "first_stopped",
        "wait_runs", "stop_log", "clients_closed", "framework_stopped",
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("drain_ok", [True, False])
async def test_worker_clients_and_tracer_close_after_drain(monkeypatch, drain_ok):
    """正常排空和超时均在等待结束后关闭专用池和追踪器。"""
    _patch_startup_dependencies(monkeypatch)
    manager = _ShutdownManagerStub(drain_ok=drain_ok)

    async def close_clients():
        manager.events.append(("close_clients", None))

    class Tracer:
        def shutdown(self):
            # 记录是否离开了事件循环线程：上游统一用 asyncio.to_thread 异步关闭。
            manager.events.append(
                ("close_tracer", threading.current_thread() is threading.main_thread())
            )

    monkeypatch.setattr(
        lifespan_module, "close_digital_worker_http_clients", close_clients
    )
    lifespan = create_agent_sync_lifespan(
        shutdown_manager=manager,
        agent_sync_scheduler=_SchedulerStub(),
        cancel_workflow_fn=None,
        tracer_provider=Tracer(),
        graceful_shutdown_timeout_seconds=1.0,
    )
    async with lifespan(FastAPI()):
        pass
    assert [name for name, _ in manager.events] == [
        "running", "draining", "wait_runs", "stop_log", "close_clients", "close_tracer"
    ]
    # tracer 只在最后关闭一次，且必须在线程池线程里执行（不在事件循环主线程）。
    tracer_closes = [on_main for name, on_main in manager.events if name == "close_tracer"]
    assert tracer_closes == [False]


@pytest.mark.asyncio
async def test_real_agentos_keeps_database_open_until_run_persisted(monkeypatch):
    """真实 AgentOS 在排空期间保持数据库可用，终态实际落库后才清理资源。"""
    _patch_startup_dependencies(monkeypatch)
    manager = GracefulShutdownManager()
    events = []
    engine = create_engine(
        "sqlite://",
        poolclass=StaticPool,
        connect_args={"check_same_thread": False},
    )
    db = SqliteDb(id="drain-test", db_engine=engine)

    def close_database():
        events.append("database_closed")

    monkeypatch.setattr(db, "close", close_database, raising=False)

    @asynccontextmanager
    async def base_lifespan(app):
        events.append("framework_started")
        yield
        events.append("framework_closed")

    app = AgentOS(
        db=db,
        base_app=FastAPI(lifespan=base_lifespan),
        telemetry=False,
        auto_provision_dbs=False,
    ).get_app()

    class _TracerStub:
        """记录 tracer 收尾时刻，用于断言它早于框架关闭数据库。"""

        def shutdown(self):
            events.append("tracer_closed")

    install_agent_sync_lifespan(
        app,
        create_agent_sync_lifespan(
            shutdown_manager=manager,
            agent_sync_scheduler=_SchedulerStub(),
            cancel_workflow_fn=None,
            tracer_provider=_TracerStub(),
            graceful_shutdown_timeout_seconds=1.0,
        ),
    )

    async def finish_run():
        while not manager.is_draining():
            await asyncio.sleep(0)
        assert "database_closed" not in events
        session = WorkflowSession(
            session_id="drain-session",
            workflow_id="workflow",
            runs=[
                WorkflowRunOutput(
                    run_id="drain-run", status=RunStatus.completed, content="done"
                )
            ],
        )
        assert await asyncio.to_thread(db.upsert_session, session) is not None
        await asyncio.to_thread(
            db.upsert_run, session.runs[0], session_id=session.session_id
        )
        events.append("session_persisted")
        await manager.unregister_workflow_run("drain-run", "completed")

    try:
        async with app.router.lifespan_context(app):
            await manager.register_workflow_run(
                run_id="drain-run", session_id="drain-session", register_reason="start"
            )
            run_task = asyncio.create_task(finish_run())
        await run_task
        assert events == [
            "framework_started",
            "session_persisted",
            "tracer_closed",
            "database_closed",
            "framework_closed",
        ]
        stored = await asyncio.to_thread(
            db.get_session, "drain-session", session_type=SessionType.WORKFLOW
        )
        assert stored.runs[0].status == RunStatus.completed
        assert stored.runs[0].content == "done"
    finally:
        await manager.stop_draining_log()
        await asyncio.to_thread(engine.dispose)
