"""条件收口的跨连接竞态、线程卸载及取消等待回归。"""

import asyncio
import threading
from functools import partial
from types import SimpleNamespace

import pytest
from agno.db.base import SessionType
from agno.db.sqlite import SqliteDb
from agno.run.base import RunStatus
from agno.run.workflow import WorkflowRunOutput
from agno.session.workflow import WorkflowSession
from sqlalchemy import text

from utils.run_row import finalize_run_row
from workflow.run_persistence import afinalize_workflow_run


@pytest.mark.parametrize("concurrent_status", ["CANCELLED", "RUNNING"])
@pytest.mark.asyncio
async def test_concurrent_commit_after_stale_finalize_read(tmp_path, concurrent_status):
    """旧快照不能覆盖取消终态；仍活跃时收口必须保留并发提交的最新字段。"""
    db = SqliteDb(db_file=str(tmp_path / "race.db"))
    db.upsert_session(WorkflowSession(session_id="s1", user_id="owner"))
    db.upsert_run(
        WorkflowRunOutput(
            run_id="r1", session_id="s1", status=RunStatus.running, metadata={}
        ),
        session_id="s1", user_id="owner",
    )
    stale = db.get_session("s1", session_type=SessionType.WORKFLOW)
    started, release = threading.Event(), threading.Event()
    read = asyncio.Event()

    def cancel():
        """独立连接持有未提交的取消写入，不使用进程内运行锁。"""
        with db.db_engine.begin() as connection:
            connection.execute(text(
                """UPDATE agno_runs SET status=:status,
                   run_data=json_set(run_data, '$.status', :status,
                                     '$.content', 'new content',
                                     '$.metadata.latest', 'kept')"""
            ), {"status": concurrent_status})
            started.set()
            assert release.wait(timeout=5)

    async def get_stale(**kwargs):
        """模拟锁外会话读取已拿到的旧快照。"""
        read.set()
        return stale

    cancellation = asyncio.create_task(asyncio.to_thread(cancel))
    finalization = None
    try:
        assert await asyncio.to_thread(started.wait, 5)
        finalization = asyncio.create_task(finalize_run_row(
            aget_session=get_stale,
            afinalize_run=partial(afinalize_workflow_run, SimpleNamespace(db=db)),
            session_id="s1", run_id="r1", status=RunStatus.error, reason="stale",
        ))
        await read.wait()
        await asyncio.sleep(0.05)
        assert not finalization.done()
        release.set()
        await cancellation
        assert await finalization is (concurrent_status == "RUNNING")
        assert stale.runs[0].status == RunStatus.running
        fresh = db.get_session("s1", session_type=SessionType.WORKFLOW)
        expected = (
            RunStatus.error if concurrent_status == "RUNNING" else RunStatus.cancelled
        )
        assert fresh.runs[0].status == expected
        assert fresh.runs[0].metadata["latest"] == "kept"
        assert fresh.runs[0].content == (
            "stale" if concurrent_status == "RUNNING" else "new content"
        )
    finally:
        release.set()
        await asyncio.gather(
            cancellation,
            *([finalization] if finalization is not None else []),
            return_exceptions=True,
        )
        db.db_engine.dispose()


@pytest.mark.asyncio
async def test_cancel_waits_for_conditional_write(monkeypatch):
    """同步条件更新不阻塞循环，首次取消等待事务完成后才向调用方传播。"""
    started, release, committed = (
        threading.Event(), threading.Event(), threading.Event()
    )

    def write(*args, **kwargs):
        """模拟仍在执行的数据库事务。"""
        started.set()
        assert release.wait(timeout=5)
        committed.set()
        return False

    monkeypatch.setattr("db.run_finalization.finalize_run", write)
    task = asyncio.create_task(afinalize_workflow_run(
        SimpleNamespace(db=object()), session_id="s1", run_id="r1",
        status=RunStatus.error, reason="", markers={},
    ))
    try:
        assert await asyncio.to_thread(started.wait, 5)
        task.cancel()
        await asyncio.sleep(0.05)
        assert not task.done()
        assert not committed.is_set()
    finally:
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert committed.is_set()


@pytest.mark.asyncio
async def test_unsupported_storage_never_falls_back_to_upsert():
    """存储不支持原子事务时失败关闭，且不修改锁外读到的共享对象。"""
    row = WorkflowRunOutput(run_id="r1", status=RunStatus.running)

    async def get_session(**kwargs):
        return SimpleNamespace(runs=[row], user_id="owner")

    assert await finalize_run_row(
        aget_session=get_session,
        afinalize_run=partial(afinalize_workflow_run, SimpleNamespace(db=object())),
        session_id="s1", run_id="r1", status=RunStatus.error,
    ) is False
    assert row.status == RunStatus.running
