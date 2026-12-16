# coding=utf-8
"""``workflow.run_persistence.asave_workflow_run`` 的线程卸载语义。

agno 3.1.2 的 ``Workflow.asave_run`` 在同步 DB 下直接在事件循环线程写库，而
``asave_session`` 会 ``asyncio.to_thread``；项目门面必须把同步 DB 的 run 写移到工作
线程，异步 DB 则继续走框架的异步入口。
"""

from __future__ import annotations

import asyncio
import os
import sys
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from agno.db.base import AsyncBaseDb
from agno.db.in_memory import InMemoryDb
from agno.media.storage.base import AsyncMediaStorage
from agno.run.base import RunStatus
from agno.run.workflow import WorkflowRunOutput
from agno.session.workflow import WorkflowSession
from agno.workflow import Workflow

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from workflow.event_storage_filter import EventStorageFilterMixin  # noqa: E402
from workflow.run_persistence import (  # noqa: E402
    apersist_workflow_session_and_run,
    asave_workflow_run,
    can_offload_sync_write,
)


class _SyncWorkflow:
    """同步 DB 替身：记录 ``save_run`` 的执行线程与参数。"""

    def __init__(self) -> None:
        # 真实 agno 同步 DB 类型（BaseDb 子类），门面才会选择 save_run 线程卸载路径。
        self.db = InMemoryDb()
        self.store_media = False
        self.media_storage = None
        self.saved: list[tuple] = []

    def save_run(self, run, *, session_id, user_id=None, run_index=None) -> None:
        self.saved.append(
            (threading.get_ident(), run, session_id, user_id, run_index)
        )

    async def asave_run(self, run, *, session_id, user_id=None, run_index=None) -> None:
        raise AssertionError("同步 DB 不应走 Workflow.asave_run")


class _AsyncWorkflow:
    """异步 DB 替身：应直接 await 框架的 ``asave_run``。"""

    def __init__(self) -> None:
        self.db = MagicMock(spec=AsyncBaseDb)
        self.saved: list[tuple] = []

    async def asave_run(self, run, *, session_id, user_id=None, run_index=None) -> None:
        self.saved.append((run, session_id, user_id, run_index))

    def save_run(self, run, *, session_id, user_id=None, run_index=None) -> None:
        raise AssertionError("异步 DB 不应走同步 save_run")


def test_sync_db_run_save_is_offloaded_to_worker_thread():
    workflow = _SyncWorkflow()
    main_thread = threading.get_ident()
    run = object()

    asyncio.run(
        asave_workflow_run(
            workflow, run, session_id="s-1", user_id="u@x.com", run_index=3
        )
    )

    assert len(workflow.saved) == 1
    thread_id, saved_run, session_id, user_id, run_index = workflow.saved[0]
    assert thread_id != main_thread
    assert saved_run is run
    assert (session_id, user_id, run_index) == ("s-1", "u@x.com", 3)


@pytest.mark.parametrize("entrypoint", ["framework", "facade", "session"])
@pytest.mark.asyncio
async def test_sync_writes_share_run_order_across_workflow_instances(entrypoint):
    """三个写入口跨工作流副本共用顺序，且不阻塞其他运行或事件循环。"""
    started = threading.Event()
    release = threading.Event()
    cancelled_started = threading.Event()
    writes: list[tuple[str, str, int]] = []

    class _BlockingDb(InMemoryDb):
        def upsert_run(self, run, session_id, user_id=None, run_index=None):
            snapshot = run.to_dict()
            if snapshot["status"] == RunStatus.paused.value:
                started.set()
                assert release.wait(timeout=5)
            elif run.run_id == "r1":
                cancelled_started.set()
            writes.append((run.run_id, snapshot["status"], threading.get_ident()))

    class _Host(EventStorageFilterMixin, Workflow):
        pass

    db = _BlockingDb()
    original = _Host(id="w1", db=db)
    replica = _Host(id="w1", db=db)
    paused = WorkflowRunOutput(
        run_id="r1", session_id="s1", status=RunStatus.paused, events=[]
    )
    cancelled = WorkflowRunOutput(
        run_id="r1", session_id="s1", status=RunStatus.cancelled, events=[]
    )

    async def save_paused():
        """从指定入口提交旧暂停快照。"""
        if entrypoint == "framework":
            await original.asave_run(paused, "s1")
        elif entrypoint == "facade":
            await asave_workflow_run(original, paused, session_id="s1")
        else:
            session = WorkflowSession(
                session_id="s1", runs=[paused], session_data={}
            )
            await apersist_workflow_session_and_run(original, session, paused)

    first = asyncio.create_task(save_paused())
    second = None
    try:
        assert await asyncio.to_thread(started.wait, 5)
        if entrypoint == "facade":
            second = asyncio.create_task(replica.asave_run(cancelled, "s1"))
        else:
            second = asyncio.create_task(
                asave_workflow_run(replica, cancelled, session_id="s1")
            )
        unrelated = WorkflowRunOutput(
            run_id="r2", session_id="s1", status=RunStatus.completed
        )
        await asyncio.wait_for(replica.asave_run(unrelated, "s1"), timeout=5)
        await asyncio.sleep(0.05)
        assert not cancelled_started.is_set()
        assert not second.done()
    finally:
        release.set()
        await asyncio.gather(first, *([second] if second is not None else []))

    assert [status for run_id, status, _ in writes if run_id == "r1"] == [
        RunStatus.paused.value,
        RunStatus.cancelled.value,
    ]
    assert all(thread_id != threading.get_ident() for _, _, thread_id in writes)


@pytest.mark.asyncio
async def test_repeated_cancel_keeps_run_locked_until_thread_finishes():
    """二次取消只放弃等待，不能让后续取消终态越过仍在执行的旧写入。"""
    started = threading.Event()
    release = threading.Event()
    writes: list[str] = []

    class _BlockingWorkflow(_SyncWorkflow):
        def save_run(self, run, **kwargs):
            if run.status == "paused":
                started.set()
                assert release.wait(timeout=5)
            writes.append(run.status)

    workflow = _BlockingWorkflow()
    first = asyncio.create_task(
        asave_workflow_run(
            workflow,
            SimpleNamespace(run_id="r1", status="paused"),
            session_id="s1",
        )
    )
    second = None
    try:
        assert await asyncio.to_thread(started.wait, 5)
        first.cancel()
        await asyncio.sleep(0)
        assert not first.done()
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        second = asyncio.create_task(
            asave_workflow_run(
                workflow,
                SimpleNamespace(run_id="r1", status="cancelled"),
                session_id="s1",
            )
        )
        await asyncio.sleep(0.05)
        assert writes == []
        assert not second.done()
    finally:
        release.set()
        await asyncio.gather(
            first,
            *([second] if second is not None else []),
            return_exceptions=True,
        )
    assert writes == ["paused", "cancelled"]


@pytest.mark.asyncio
async def test_failed_write_releases_run_lock():
    """失败的写入不能遗留锁，阻塞同一运行的后续写入。"""

    class _FailingWorkflow(_SyncWorkflow):
        def save_run(self, run, **kwargs):
            if run.status == "paused":
                raise RuntimeError("write failed")
            super().save_run(run, **kwargs)

    workflow = _FailingWorkflow()
    with pytest.raises(RuntimeError, match="write failed"):
        await asave_workflow_run(
            workflow,
            SimpleNamespace(run_id="r1", status="paused"),
            session_id="s1",
        )
    await asyncio.wait_for(
        asave_workflow_run(
            workflow,
            SimpleNamespace(run_id="r1", status="cancelled"),
            session_id="s1",
        ),
        timeout=5,
    )
    assert len(workflow.saved) == 1


@pytest.mark.parametrize("async_media", [False, True])
@pytest.mark.asyncio
async def test_session_and_run_keeps_async_framework_path(async_media):
    """异步数据库或异步媒体存储不能被分派到同步双写入口。"""
    workflow = SimpleNamespace(
        db=InMemoryDb() if async_media else MagicMock(spec=AsyncBaseDb),
        save_run=MagicMock(),
        store_media=True,
        media_storage=MagicMock(spec=AsyncMediaStorage) if async_media else None,
        _apersist_session_and_run=AsyncMock(),
        _persist_session_and_run=MagicMock(),
    )
    session, run = object(), object()
    await apersist_workflow_session_and_run(workflow, session, run)
    workflow._apersist_session_and_run.assert_awaited_once_with(session, run)
    workflow._persist_session_and_run.assert_not_called()


def test_async_db_run_save_uses_framework_asave_run():
    workflow = _AsyncWorkflow()
    run = object()

    asyncio.run(asave_workflow_run(workflow, run, session_id="s-1", user_id="u"))

    assert workflow.saved == [(run, "s-1", "u", None)]


def test_no_db_is_a_noop():
    class _NoDbWorkflow:
        db = None

        def save_run(self, *args, **kwargs) -> None:
            raise AssertionError("无 DB 不应写 run")

    asyncio.run(asave_workflow_run(_NoDbWorkflow(), object(), session_id="s-1"))


def test_non_agno_db_falls_back_to_injected_asave_run():
    """测试替身/自定义存储的 db 不是 agno BaseDb：不能走 Workflow.save_run。"""

    class _CustomWorkflow:
        db = object()

        def __init__(self) -> None:
            self.saved: list[tuple] = []

        async def asave_run(
            self, run, *, session_id, user_id=None, run_index=None
        ) -> None:
            self.saved.append((run, session_id, user_id, run_index))

        def save_run(self, *args, **kwargs) -> None:
            raise AssertionError("非 agno DB 不应走 save_run")

    workflow = _CustomWorkflow()
    run = object()
    asyncio.run(asave_workflow_run(workflow, run, session_id="s-1", user_id="u"))
    assert workflow.saved == [(run, "s-1", "u", None)]


def test_can_offload_sync_write_accepts_only_sync_agno_db():
    """判据只放行"同步 agno DB + 可调用 save_run"，其余一律退回框架入口。"""
    assert can_offload_sync_write(_SyncWorkflow()) is True
    assert can_offload_sync_write(_AsyncWorkflow()) is False

    class _NoDbWorkflow:
        db = None

        def save_run(self, *args, **kwargs) -> None: ...

    class _CustomDbWorkflow:
        db = object()

        def save_run(self, *args, **kwargs) -> None: ...

    class _NoSaveRunWorkflow:
        db = InMemoryDb()
        save_run = None

    class _AsyncSaveRunWorkflow:
        db = InMemoryDb()

        async def save_run(self, *args, **kwargs) -> None: ...

    assert can_offload_sync_write(_NoDbWorkflow()) is False
    assert can_offload_sync_write(_CustomDbWorkflow()) is False
    assert can_offload_sync_write(_NoSaveRunWorkflow()) is False
    assert can_offload_sync_write(_AsyncSaveRunWorkflow()) is False


def test_can_offload_sync_write_rejects_async_media_storage():
    """同步 DB + 异步媒体是框架拒绝交给 ``Workflow.save_run`` 的组合。"""

    class _MediaWorkflow:
        def __init__(self) -> None:
            self.db = InMemoryDb()
            self.store_media = True
            self.media_storage: object = MagicMock(spec=AsyncMediaStorage)

        def save_run(self, *args, **kwargs) -> None: ...

    workflow = _MediaWorkflow()
    assert can_offload_sync_write(workflow) is False

    # 同步媒体存储不触发拒绝分支（媒体卸载由 save_run 内部完成）
    workflow.media_storage = object()
    assert can_offload_sync_write(workflow) is True


@pytest.mark.asyncio
async def test_cancel_waits_for_offloaded_write_to_commit():
    """取消不能先于工作线程提交：调用方的收口必须看到最新 DB 状态。

    直接 ``await asyncio.to_thread`` 时取消立即上抛，而线程仍可能在之后提交；
    mailbox 唤醒会据此读到"行不存在"、漏掉随后写入的 RUNNING 孤儿行。
    """
    started = threading.Event()
    release = threading.Event()
    order: list[str] = []

    class _BlockingWorkflow(_SyncWorkflow):
        def save_run(self, run, *, session_id, user_id=None, run_index=None) -> None:
            order.append("save_started")
            started.set()
            assert release.wait(timeout=5), "测试未放行工作线程"
            super().save_run(
                run, session_id=session_id, user_id=user_id, run_index=run_index
            )
            order.append("save_committed")

    workflow = _BlockingWorkflow()
    task = asyncio.create_task(
        asave_workflow_run(workflow, object(), session_id="s-1")
    )
    assert await asyncio.to_thread(started.wait, 5)
    task.cancel()
    await asyncio.sleep(0.05)
    # 取消已送达，写入仍在线程里：任务必须继续等，不能提前把取消抛给调用方。
    assert not task.done()
    assert order == ["save_started"]

    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert order == ["save_started", "save_committed"]
    assert len(workflow.saved) == 1
