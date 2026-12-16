# coding=utf-8
"""阶段二事件过滤必须挂在 run 写入口（agno 3.x 的 runs 表）。

agno 3.x 起 run 独立成 runs 表，``db.upsert_run`` 直接序列化
``run.to_dict()``（其中 ``events`` 原样落库）；而 ``upsert_session`` 走
``session.to_dict(include_runs=False)``，不再携带 runs。因此
``EventStorageFilterMixin`` 只在 ``save_session``/``asave_session`` 上做过滤会被完全
绕过——中间事件（心跳、Team 中间内容）照样落库、自定义事件的声明外字段照样丢失。

本用例直接调用 run 写入口，断言过滤真的生效且写完后事件被恢复。
"""

from __future__ import annotations

import asyncio
import threading
from typing import Any
from unittest.mock import MagicMock

from agno.db.base import AsyncBaseDb
from agno.db.in_memory import InMemoryDb
from agno.run.agent import RunContentEvent
from agno.run.team import IntermediateRunContentEvent
from agno.run.workflow import WorkflowRunOutput
from agno.workflow import Workflow

from workflow.event_storage_filter import EventStorageFilterMixin


class _RunSink:
    """承接 ``super().save_run`` / ``asave_run``，记录被序列化落库的内容。"""

    def __init__(self) -> None:
        self.persisted: list[dict[str, Any]] = []

    def save_run(self, run: Any, session_id: str, user_id: Any = None, run_index: Any = None) -> None:
        self.persisted.append(run.to_dict())

    async def asave_run(self, run: Any, session_id: str, user_id: Any = None, run_index: Any = None) -> None:
        self.persisted.append(run.to_dict())


class _ThreadSink(_RunSink):
    """记录写入口的执行线程，并提供同步 DB 卸载判据所需的属性。"""

    def __init__(self, db: Any) -> None:
        super().__init__()
        self.db = db
        self.store_media = False
        self.media_storage = None
        self.thread_ids: list[int] = []

    def save_run(self, run: Any, session_id: str, user_id: Any = None, run_index: Any = None) -> None:
        self.thread_ids.append(threading.get_ident())
        super().save_run(run, session_id, user_id, run_index)

    async def asave_run(self, run: Any, session_id: str, user_id: Any = None, run_index: Any = None) -> None:
        self.thread_ids.append(threading.get_ident())
        await super().asave_run(run, session_id, user_id, run_index)


class _Host(EventStorageFilterMixin, _RunSink):
    """最小宿主：只验证 run 写入口的过滤行为。"""


class _ThreadHost(EventStorageFilterMixin, _ThreadSink):
    """带 DB 属性的宿主：验证同步 DB 卸载与过滤语义同时成立。"""


class _ThreadRecordingDb(InMemoryDb):
    """记录 ``upsert_run`` 的执行线程，用于端到端断言卸载生效。"""

    def __init__(self) -> None:
        super().__init__()
        self.upsert_thread_ids: list[int] = []

    def upsert_run(self, run: Any, session_id: str, user_id: Any = None, run_index: Any = None) -> None:
        self.upsert_thread_ids.append(threading.get_ident())
        super().upsert_run(run=run, session_id=session_id, user_id=user_id, run_index=run_index)


class _RealWorkflowHost(EventStorageFilterMixin, Workflow):
    """真实 agno ``Workflow`` + 过滤 mixin，走完整的 ``save_run`` → ``upsert_run`` 链路。"""


def _events() -> list[Any]:
    return [
        RunContentEvent(run_id="r1", content="hel"),
        RunContentEvent(run_id="r1", content="lo"),
        IntermediateRunContentEvent(run_id="r1", content="应被丢弃"),
    ]


def test_save_run_filters_events_and_restores_original():
    """同步入口：中间事件被丢弃、连续内容增量被合并，且内存 events 被恢复。"""
    host = _Host()
    run = WorkflowRunOutput(run_id="r1", session_id="s1", events=_events())
    original = run.events

    host.save_run(run, "s1", "u1")

    assert len(host.persisted) == 1
    stored = host.persisted[0]["events"]
    stored_values = [event["event"] for event in stored]
    assert "TeamRunIntermediateContent" not in stored_values
    # 两条 RunContent 合并为一条，内容拼接
    content_events = [event for event in stored if event["event"] == "RunContent"]
    assert len(content_events) == 1
    assert content_events[0]["content"] == "hello"
    # 写完后恢复原引用，避免后续读取 / 二次写入看到被改写的事件列表
    assert run.events is original


def test_asave_run_filters_events_and_restores_original():
    """异步入口语义与同步入口一致（框架走 ``_apersist_session_and_run``）。"""
    host = _Host()
    run = WorkflowRunOutput(run_id="r1", session_id="s1", events=_events())
    original = run.events

    asyncio.run(host.asave_run(run, "s1", "u1"))

    assert len(host.persisted) == 1
    stored_values = [event["event"] for event in host.persisted[0]["events"]]
    assert "TeamRunIntermediateContent" not in stored_values
    assert run.events is original


def test_asave_run_offloads_sync_db_write_to_worker_thread():
    """同步 DB 下异步入口把整条落库链交给工作线程（含过滤与事件恢复）。

    框架内部的 ``_apersist_session_and_run`` 走 ``self.asave_run``，若不在本入口分流，
    ``run.to_dict()`` / ``sanitize_postgres_strings`` / ``db.upsert_run`` 会直接在事件
    循环线程执行，长会话会阻塞同进程 SSE。
    """
    host = _ThreadHost(InMemoryDb())
    main_thread = threading.get_ident()
    run = WorkflowRunOutput(run_id="r1", session_id="s1", events=_events())
    original = run.events

    asyncio.run(host.asave_run(run, "s1", "u1", 2))

    assert host.thread_ids and host.thread_ids[0] != main_thread
    assert len(host.persisted) == 1
    stored_values = [event["event"] for event in host.persisted[0]["events"]]
    assert "TeamRunIntermediateContent" not in stored_values
    # 过滤只发生一次：两条 RunContent 合并为 hello，而不是被二次处理/拆分
    content_events = [event for event in host.persisted[0]["events"] if event["event"] == "RunContent"]
    assert [event["content"] for event in content_events] == ["hello"]
    assert run.events is original


def test_asave_run_keeps_framework_path_for_async_db():
    """异步 DB 没有可卸载的同步函数：仍在当前线程走框架入口。"""
    host = _ThreadHost(MagicMock(spec=AsyncBaseDb))
    main_thread = threading.get_ident()
    run = WorkflowRunOutput(run_id="r1", session_id="s1", events=_events())

    asyncio.run(host.asave_run(run, "s1", "u1"))

    assert host.thread_ids == [main_thread]
    assert len(host.persisted) == 1


def test_real_workflow_upsert_run_leaves_event_loop():
    """端到端回归：``db.upsert_run``（含 to_dict / sanitize）不得在事件循环线程执行。

    这是看门狗抓到的那次卡顿的直接回归用例：框架内部 ``_apersist_session_and_run``
    调 ``self.asave_run``，必须经 mixin 分流后在工作线程里落到 ``db.upsert_run``。
    """
    db = _ThreadRecordingDb()
    workflow = _RealWorkflowHost(id="w1", name="w", db=db)
    run = WorkflowRunOutput(run_id="r1", session_id="s1", events=_events())
    main_thread = threading.get_ident()

    asyncio.run(workflow.asave_run(run, "s1"))

    assert db.upsert_thread_ids and db.upsert_thread_ids[0] != main_thread


def test_offloaded_save_keeps_events_appended_during_write():
    """写窗口内追加到 ``run.events`` 的事件不能被恢复逻辑吞掉。

    卸载路径必须在副本上做过滤：若在工作线程里替换运行中 run 的 ``events`` 列表，写库
    期间事件循环侧追加的事件会随 ``finally: run.events = original`` 一起被丢弃。
    """
    started = threading.Event()
    release = threading.Event()

    class _BlockingDb(InMemoryDb):
        def upsert_run(self, run: Any, session_id: str, user_id: Any = None, run_index: Any = None) -> None:
            started.set()
            assert release.wait(timeout=5), "测试未放行写库"
            super().upsert_run(run=run, session_id=session_id, user_id=user_id, run_index=run_index)

    workflow = _RealWorkflowHost(id="w1", name="w", db=_BlockingDb())
    run = WorkflowRunOutput(run_id="r1", session_id="s1", events=_events())
    late = RunContentEvent(run_id="r1", content="窗口内追加")

    async def scenario() -> None:
        task = asyncio.create_task(workflow.asave_run(run, "s1"))
        assert await asyncio.to_thread(started.wait, 5)
        run.events.append(late)
        release.set()
        await task

    asyncio.run(scenario())

    assert late in run.events
