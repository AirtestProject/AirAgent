# coding=utf-8
"""``ContinueBackgroundMixin`` 的单元测试（与 agno 3.x 事件流设计对齐）。

mixin 现在只负责三件事，本文件按这三件事组织：

1. ``ContinueSSESubscription``：原始 ``/continue`` 连接的 SSE 订阅语义
   （publish / complete / disconnect，关闭迭代器不取消后台续跑）；
2. ``start_background_continue``：启动 detached task，task 内消费 ``acontinue_run``
   的事件管道，逐个经 ``_apublish_stream_event`` 写入事件流，再把带序号的 SSE
   帧推给原始连接（``WorkflowRunOutput`` 快照不当事件发布）；
3. finally：按终态调 ``acomplete_run``（状态 + 唤醒 tail 的哨兵一次写入）、
   关闭订阅、释放 continue 锁。

不覆盖的部分：非 background 的透传分流、202/锁竞争、paused 与 ownership 二次校验
都在路由层（``api/continue_background_router.py``，见
``tests/test_continue_background_router.py``）——mixin 已不再覆写
``_acontinue_execute_stream``，对这些行为做单元测试只会测到 fake 基类。
"""

from __future__ import annotations

import asyncio
import threading
from typing import Any
from unittest.mock import AsyncMock

import pytest

from agno.db.in_memory import InMemoryDb
from agno.run.base import RunStatus
from agno.run.workflow import WorkflowErrorEvent, WorkflowPausedEvent, WorkflowRunOutput
from agno.session.workflow import WorkflowSession
from agno.workflow import Workflow
from workflow.continue_background_mixin import (
    ContinueBackgroundMixin,
    ContinueSSESubscription,
)
from workflow.event_storage_filter import EventStorageFilterMixin

_RUN_ID = "run-1"
_SESSION_ID = "sess-1"
_OWNER = "pod:test:abc"


def _make_run_response(status: RunStatus | None) -> WorkflowRunOutput:
    """构造 finally 判定用的 run 快照。"""
    return WorkflowRunOutput(
        run_id=_RUN_ID,
        session_id=_SESSION_ID,
        workflow_id="wf-1",
        workflow_name="WF",
        status=status,
    )


class _Event:
    """最小事件对象：mixin 只读 ``event`` 字段（SSE 格式化在测试中被桩掉）。"""

    def __init__(self, event: str) -> None:
        self.event = event


class _FakeWorkflowBase:
    """承载 mixin 依赖的最小宿主：事件管道与 run 快照都可注入。

    ``acontinue_run`` 与 ``OrchestrationWorkflow.acontinue_run`` 同形：async 函数
    返回 async iterator（因此 mixin 里是 ``await`` 后再 ``async for``）。
    """

    def __init__(self) -> None:
        self.id = "wf-1"
        self.name = "WF"
        self.continue_events: list[Any] = []
        self.continue_kwargs: dict[str, Any] = {}
        self.continue_error: Exception | None = None
        self.run_output: WorkflowRunOutput | None = _make_run_response(RunStatus.completed)
        # 经框架发布入口写入事件流的 (event, run_id)
        self.published: list[tuple[Any, str]] = []
        self.session = None

    async def acontinue_run(self, **kwargs):
        self.continue_kwargs = kwargs
        if self.continue_error is not None:
            raise self.continue_error

        async def _gen():
            for event in self.continue_events:
                await asyncio.sleep(0)  # 逐事件让出事件循环，贴近真实产出节奏
                yield event

        return _gen()

    async def _apublish_stream_event(self, event, run_id, websocket_handler=None) -> int:
        """发布事件并返回序号（宿主类的真实实现挂在事件流上）。"""
        self.published.append((event, run_id))
        return len(self.published) - 1

    async def aget_run_output(self, *, run_id, session_id, user_id=None, **kwargs):
        return self.run_output

    async def aget_session(self, *, session_id):
        return None


class _FakeHost(ContinueBackgroundMixin, _FakeWorkflowBase):
    """mixin 混入 fake 宿主。"""

    def __init__(self) -> None:
        _FakeWorkflowBase.__init__(self)


def _stub_deps(monkeypatch) -> tuple[list[tuple[str, RunStatus]], list[tuple[str, str]]]:
    """桩掉跨模块依赖，返回 ``(终态写入记录, 锁释放记录)``。

    - ``acomplete_run`` 在 ``_drive_background_continue`` 内是函数级 import
      （``from utils.event_stream import acomplete_run``），故补丁打在
      ``utils.event_stream`` 上；
    - ``release_continue_lock`` 是模块级导入的异步函数；
    - ``format_sse_event_with_index`` 同样是函数级 import，输出便于断言的帧。
    """
    import agno.workflow.workflow as wf_mod

    import workflow.continue_background_mixin as mod

    completed: list[tuple[str, RunStatus]] = []
    released: list[tuple[str, str]] = []

    async def _fake_acomplete_run(run_id, status, *, retention=None):
        completed.append((run_id, status))

    monkeypatch.setattr("utils.event_stream.acomplete_run", _fake_acomplete_run)
    monkeypatch.setattr(
        mod,
        "release_continue_lock",
        AsyncMock(side_effect=lambda run_id, owner: released.append((run_id, owner))),
    )
    monkeypatch.setattr(
        "agno.os.utils.format_sse_event_with_index",
        lambda event, event_index, run_id: f"frame:{run_id}:{event_index}\n\n",
    )
    monkeypatch.setattr(wf_mod, "_workflow_background_tasks", set(), raising=False)
    return completed, released


def _start(host: _FakeHost, *, stream_to_client: bool, background_tasks: Any = None):
    """按路由层的调用口径启动后台续跑。"""
    return host.start_background_continue(
        run_id=_RUN_ID,
        session_id=_SESSION_ID,
        step_requirements=[],
        continue_lock_owner=_OWNER,
        stream_to_client=stream_to_client,
        user_id=None,
        background_tasks=background_tasks,
    )


# ── ContinueSSESubscription ──────────────────────────────────────────


@pytest.mark.asyncio
async def test_subscription_publishes_then_completes_iteration():
    """complete() 的哨兵结束迭代；此前的帧按序产出。"""
    subscription = ContinueSSESubscription()
    await subscription.publish("frame-1")
    await subscription.publish("frame-2")
    await subscription.complete()

    assert [frame async for frame in subscription.iter_sse()] == ["frame-1", "frame-2"]


@pytest.mark.asyncio
async def test_subscription_disconnect_drops_buffering():
    """关闭/断线后不再缓存事件、也不再投递结束哨兵。

    「不再缓存」没有公开读接口，这里直接查内部队列与连接标志（该类就在被测模块内）。
    """
    subscription = ContinueSSESubscription()
    await subscription.publish("frame-1")

    iterator = subscription.iter_sse()
    assert await iterator.__anext__() == "frame-1"
    await iterator.aclose()  # 模拟客户端断开（Starlette 断开时同此）

    assert subscription._connected is False
    await subscription.publish("frame-2")
    await subscription.complete()
    assert subscription._queue.empty()


# ── start_background_continue / detached producer ────────────────────


@pytest.mark.asyncio
async def test_background_continue_streams_events_and_writes_terminal(monkeypatch):
    """事件逐个写入事件流并推给原始连接；终态一次写入；锁释放。"""
    import agno.workflow.workflow as wf_mod

    host = _FakeHost()
    completed, released = _stub_deps(monkeypatch)
    host.run_output = _make_run_response(RunStatus.completed)
    started, finished = _Event("WorkflowStarted"), _Event("WorkflowCompleted")
    # 事件管道里可能混入 run 快照对象：它不是客户端事件，不得进入事件流
    host.continue_events = [_make_run_response(RunStatus.completed), started, finished]

    handle = _start(host, stream_to_client=True)
    # detached task 在返回响应前就已登记（客户端首事件前断开也能接管）
    assert handle.task in wf_mod._workflow_background_tasks
    assert handle.subscription is not None

    frames = [frame async for frame in handle.subscription.iter_sse()]
    await asyncio.wait_for(handle.task, timeout=5)

    # 每个事件经 _apublish_stream_event 写入事件流；run 快照被跳过
    assert [event for event, _ in host.published] == [started, finished]
    assert all(run_id == _RUN_ID for _, run_id in host.published)
    # SSE 帧使用发布返回的序号，与事件流条目一一对应
    assert frames == [f"frame:{_RUN_ID}:0\n\n", f"frame:{_RUN_ID}:1\n\n"]
    # detached task 以 background=False 驱动完整事件管道
    assert host.continue_kwargs["background"] is False
    assert host.continue_kwargs["stream"] is True
    # 终态：状态 + 哨兵一次写入；锁释放
    assert completed == [(_RUN_ID, RunStatus.completed)]
    assert released == [(_RUN_ID, _OWNER)]


@pytest.mark.asyncio
async def test_background_continue_without_stream_creates_no_subscription(monkeypatch):
    """stream=false：仍跑完整管道，但不创建原始 SSE 订阅。"""
    host = _FakeHost()
    completed, released = _stub_deps(monkeypatch)
    host.run_output = _make_run_response(RunStatus.completed)
    host.continue_events = [_Event("WorkflowCompleted")]

    handle = _start(host, stream_to_client=False)
    assert handle.subscription is None

    await asyncio.wait_for(handle.task, timeout=5)
    assert len(host.published) == 1
    assert completed == [(_RUN_ID, RunStatus.completed)]
    assert released == [(_RUN_ID, _OWNER)]


@pytest.mark.asyncio
async def test_disconnect_does_not_cancel_detached_producer(monkeypatch):
    """客户端断开不得终止 detached producer：续跑仍跑至终态并写终态、释放锁。"""
    host = _FakeHost()
    completed, released = _stub_deps(monkeypatch)
    host.run_output = _make_run_response(RunStatus.completed)
    host.continue_events = [_Event("WorkflowStarted"), _Event("WorkflowCompleted")]

    handle = _start(host, stream_to_client=True)
    iterator = handle.subscription.iter_sse()
    assert await iterator.__anext__() == f"frame:{_RUN_ID}:0\n\n"
    await iterator.aclose()  # 模拟断开

    # 主连接已关闭，但 detached task 仍跑完（被 cancel 会在这里抛 CancelledError）
    await asyncio.wait_for(handle.task, timeout=5)
    assert completed == [(_RUN_ID, RunStatus.completed)]
    assert released == [(_RUN_ID, _OWNER)]


@pytest.mark.parametrize(
    "status",
    [RunStatus.completed, RunStatus.error, RunStatus.cancelled, RunStatus.paused],
)
@pytest.mark.asyncio
async def test_finally_writes_terminal_for_known_status(monkeypatch, status):
    """四种已知终态（含 paused）都写终态：状态 + 唤醒 tail 的哨兵一次完成。"""
    host = _FakeHost()
    completed, released = _stub_deps(monkeypatch)
    host.run_output = _make_run_response(status)
    host.continue_events = [_Event("WorkflowStarted")]

    handle = _start(host, stream_to_client=False)
    await asyncio.wait_for(handle.task, timeout=5)

    assert completed == [(_RUN_ID, status)]
    assert released == [(_RUN_ID, _OWNER)]


@pytest.mark.asyncio
async def test_finally_unknown_status_does_not_write_terminal(monkeypatch):
    """状态未知（run 快照取不到）时不写终态（保守），但锁必须释放。"""
    host = _FakeHost()
    completed, released = _stub_deps(monkeypatch)
    host.run_output = None
    host.continue_events = [_Event("WorkflowStarted")]

    handle = _start(host, stream_to_client=False)
    await asyncio.wait_for(handle.task, timeout=5)

    assert completed == []
    assert released == [(_RUN_ID, _OWNER)]


@pytest.mark.asyncio
async def test_paused_without_paused_event_publishes_synthesized_snapshot(monkeypatch):
    """事件管道没给出 WorkflowPaused 时，按 run 快照补一条 paused 事件。"""
    host = _FakeHost()
    completed, _ = _stub_deps(monkeypatch)
    host.run_output = _make_run_response(RunStatus.paused)
    host.continue_events = [_Event("WorkflowStarted")]

    handle = _start(host, stream_to_client=False)
    await asyncio.wait_for(handle.task, timeout=5)

    assert any(isinstance(event, WorkflowPausedEvent) for event, _ in host.published)
    assert completed == [(_RUN_ID, RunStatus.paused)]


@pytest.mark.asyncio
async def test_continue_exception_publishes_error_event(monkeypatch):
    """执行期异常：发布错误事件；run 在 DB 里仍是 paused，故终态也按 paused 收尾。"""
    host = _FakeHost()
    completed, released = _stub_deps(monkeypatch)
    host.run_output = _make_run_response(RunStatus.paused)
    host.continue_error = RuntimeError("boom")

    handle = _start(host, stream_to_client=False)
    await asyncio.wait_for(handle.task, timeout=5)

    assert any(isinstance(event, WorkflowErrorEvent) for event, _ in host.published)
    assert completed == [(_RUN_ID, RunStatus.paused)]
    assert released == [(_RUN_ID, _OWNER)]


@pytest.mark.parametrize("blocked_row", ["session", "run"])
@pytest.mark.asyncio
async def test_error_persist_cancel_waits_before_terminal_and_unlock(
    monkeypatch, blocked_row
):
    """错误收口任一行写入期间取消，都须等待提交后才发终态及释放续跑锁。"""
    completed, released = _stub_deps(monkeypatch)
    started = threading.Event()
    release = threading.Event()
    committed = threading.Event()
    threads: list[int] = []
    run = _make_run_response(RunStatus.running)
    session = WorkflowSession(
        session_id=_SESSION_ID, runs=[run], session_data={}
    )

    class _BlockingDb(InMemoryDb):
        def upsert_session(self, session, **kwargs):
            threads.append(threading.get_ident())
            if blocked_row == "session":
                started.set()
                assert release.wait(timeout=5)
            return session

        def upsert_run(self, run, session_id, user_id=None, run_index=None):
            threads.append(threading.get_ident())
            if blocked_row == "run":
                started.set()
                assert release.wait(timeout=5)
            assert run.status == RunStatus.error
            committed.set()

    class _Host(ContinueBackgroundMixin, EventStorageFilterMixin, Workflow):
        async def acontinue_run(self, **kwargs):
            raise RuntimeError("execution failed")

        async def aget_run_output(self, **kwargs):
            return run

        async def aget_session(self, **kwargs):
            return session

    host = _Host(id="wf-1", db=_BlockingDb())
    handle = _start(host, stream_to_client=False)
    try:
        assert await asyncio.to_thread(started.wait, 5)
        handle.task.cancel()
        await asyncio.sleep(0.05)
        assert not handle.task.done()
        assert not committed.is_set()
        assert completed == []
        assert released == []
    finally:
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(handle.task, timeout=5)

    assert committed.is_set()
    assert completed == [(_RUN_ID, RunStatus.error)]
    assert released == [(_RUN_ID, _OWNER)]
    assert len(threads) == 2
    assert all(thread_id != threading.get_ident() for thread_id in threads)
@pytest.mark.asyncio
async def test_continue_error_restores_owner_after_async_lock_release(monkeypatch):
    """异常续跑仍在释放锁期间保留归属，收尾后恢复调用方上下文。"""
    from workflow.continue_context import get_continue_lock_owner
    import workflow.continue_background_mixin as module

    host = _FakeHost()
    host.continue_error = RuntimeError("boom")
    _stub_deps(monkeypatch)

    async def release(run_id, owner):
        assert (run_id, owner) == (_RUN_ID, _OWNER)
        assert get_continue_lock_owner() == _OWNER
        return True

    monkeypatch.setattr(module, "release_continue_lock", release)
    await host._drive_background_continue(
        run_id=_RUN_ID, session_id=_SESSION_ID,
        step_requirements=[], continue_lock_owner=_OWNER,
        subscription=None, user_id=None, background_tasks=None,
    )

    assert get_continue_lock_owner() is None
