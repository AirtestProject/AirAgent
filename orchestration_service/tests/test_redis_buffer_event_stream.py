# coding=utf-8
"""``RedisBufferEventStream`` 适配器回归。

覆盖四件事：

1. 适配器只走 ``RedisEventsBuffer`` 的**异步**接口（``add_event_async`` /
   ``aget_events_with_cursor`` / ``aread_event_batch`` / 异步孪生状态方法），任何
   同步方法的调用都视为回归——同步 Redis 往返会冻结事件循环，正是本适配器要消除
   的问题；
2. ``add_event`` 必须把序号回填到事件对象上（``event_index``），框架的 DB 回放
   依赖它按客户端 floor 精确截断；
3. ``tail`` 用"回放游标 → XREAD 续接"实现实时转发：回放前缀与现场事件按序号去重，
   哨兵与终态/状态未知都能收敛（不再有进程内订阅管理器参与）；
4. 框架原生 ``/resume`` 生成器（不再被 monkey patch 覆写）在装上适配器后能正常
   产出回放帧，并走 DB 回退 + 序号截断。
"""

from __future__ import annotations

import asyncio
from typing import Any, Optional

import pytest
from agno.run.base import RunStatus
from agno.run.workflow import WorkflowCompletedEvent

from redis_event_buffer import StreamEventBatch
from redis_event_stream import RedisBufferEventStream

import agno_monkey_patch

_RUN_ID = "adapter-run-1"


@pytest.fixture(autouse=True)
def _apply_event_index_serialization_patch() -> None:
    """应用"workflow 事件 to_dict 携带 event_index"补丁（生产由 patch() 安装）。

    序号只有在落库往返中都保留，框架的 DB 回放才能按客户端 floor 精确截断；
    本文件所有序号相关断言都依赖该补丁，故整体 autouse。
    """
    agno_monkey_patch._patch_agno_workflow_event_to_dict_carry_event_index()


# ──────────────────────────────────────────────────────────────────────
# 测试替身
# ──────────────────────────────────────────────────────────────────────


class _FakeRedisBuffer:
    """只暴露异步接口的假缓冲；同步接口被调用即失败（断言适配器不会走同步）。

    实时读取按真实缓冲的语义建模：``aget_events_with_cursor`` 回放存量事件并给出
    "扫描结束游标"（这里用最后一条事件的序号代替 message id），``aread_event_batch``
    从该游标之后取后续事件、并回报是否读到终态哨兵。
    """

    def __init__(self) -> None:
        self.events: list[tuple[int, Any]] = []
        # 等待实时读取的事件（写入后从"回放快照"之后进入），以及待读的终态哨兵。
        self.live: list[tuple[int, Any]] = []
        self.sentinel_pending = False
        self.status: Optional[RunStatus] = None
        self.calls: list[tuple[str, Any]] = []
        self.retentions: list[Optional[int]] = []
        self.batches: list[tuple[str, Optional[bytes | str], Optional[int]]] = []
        self._next_index = 0

    # ---- 异步接口（适配器唯一允许调用的） ----
    async def add_event_async(self, run_id: str, event: Any) -> int:
        index = self._next_index
        self._next_index += 1
        self.events.append((index, event))
        self.calls.append(("add_event_async", index))
        return index

    def push_live(self, event: Any, index: Optional[int] = None) -> int:
        """模拟"回放快照之后写入 Stream"的事件：只有实时读取能看到它们。"""
        if index is None:
            index = self._next_index
            self._next_index += 1
        self.live.append((index, event))
        return index

    async def aget_events(
        self, run_id: str, last_event_index: Optional[int] = None
    ) -> list[tuple[int, Any]]:
        self.calls.append(("aget_events", last_event_index))
        start = 0 if last_event_index is None else last_event_index + 1
        return [(idx, event) for idx, event in self.events if idx >= start]

    async def aget_events_with_cursor(
        self, run_id: str, last_event_index: Optional[int] = None
    ) -> tuple[list[tuple[int, Any]], Optional[int]]:
        self.calls.append(("aget_events_with_cursor", last_event_index))
        start = 0 if last_event_index is None else last_event_index + 1
        replayed = [(idx, event) for idx, event in self.events if idx >= start]
        cursor = self.events[-1][0] if self.events else None
        return replayed, cursor

    async def aread_event_batch(
        self,
        run_id: str,
        start_redis_id: Optional[bytes | str],
        *,
        block_ms: Optional[int] = None,
        count: int = 100,
    ) -> StreamEventBatch:
        self.calls.append(("aread_event_batch", block_ms))
        self.batches.append(("read", start_redis_id, block_ms))
        batch, self.live = self.live, []
        saw_sentinel = self.sentinel_pending
        self.sentinel_pending = False
        if not batch and not saw_sentinel:
            # 真实实现会阻塞在 XREAD 上；这里让出事件循环，避免测试里空转。
            await asyncio.sleep(0.01)
        cursor: Optional[bytes | str] = batch[-1][0] if batch else start_redis_id
        return StreamEventBatch(batch, saw_sentinel, cursor)

    async def aget_run_status(self, run_id: str) -> Optional[RunStatus]:
        return self.status

    async def aget_last_index(self, run_id: str) -> int:
        return self._next_index - 1

    async def aget_event_count(self, run_id: str) -> int:
        return len(self.events)

    async def aregister_run(self, run_id: str, status: RunStatus = RunStatus.pending) -> None:
        self.calls.append(("aregister_run", status))
        self.status = status

    async def aset_run_status(self, run_id: str, status: RunStatus) -> None:
        self.calls.append(("aset_run_status", status))
        self.status = status

    async def areopen_run(
        self, run_id: str, include_error: bool = False, floor: Optional[int] = None
    ) -> bool:
        self.calls.append(("areopen_run", floor))
        self.status = RunStatus.pending
        return True

    async def aset_run_completed(
        self, run_id: str, status: RunStatus, retention: Optional[int] = None
    ) -> None:
        self.calls.append(("aset_run_completed", status))
        self.retentions.append(retention)
        self.status = status
        # 终态写入同时写哨兵（真实缓冲在同一 pipeline 内完成）。
        self.sentinel_pending = True

    async def acleanup_run(self, run_id: str) -> None:
        self.calls.append(("acleanup_run", None))

    async def areset_run_events(self, run_id: str) -> None:
        self.calls.append(("areset_run_events", None))
        self.events = []

    # ---- 同步接口（被调用即回归） ----
    def _forbidden(self, name: str) -> None:
        raise AssertionError(f"适配器不得调用同步方法 {name}")

    def add_event(self, run_id: str, event: Any) -> int:
        self._forbidden("add_event")

    def get_events(self, run_id: str, last_event_index: Optional[int] = None) -> Any:
        self._forbidden("get_events")

    def get_run_status(self, run_id: str) -> Optional[RunStatus]:
        self._forbidden("get_run_status")

    def get_last_index(self, run_id: str) -> int:
        self._forbidden("get_last_index")

    def get_event_count(self, run_id: str) -> int:
        self._forbidden("get_event_count")

    def register_run(self, run_id: str, status: RunStatus = RunStatus.pending) -> None:
        self._forbidden("register_run")

    def set_run_status(self, run_id: str, status: RunStatus) -> None:
        self._forbidden("set_run_status")

    def set_run_completed(self, run_id: str, status: RunStatus, retention: Optional[int] = None) -> None:
        self._forbidden("set_run_completed")

    def cleanup_run(self, run_id: str) -> None:
        self._forbidden("cleanup_run")


def _completed_event(content: str = "done") -> WorkflowCompletedEvent:
    return WorkflowCompletedEvent(
        run_id=_RUN_ID, workflow_name="wf", workflow_id="wf", content=content
    )


# ──────────────────────────────────────────────────────────────────────
# 适配器单元测试
# ──────────────────────────────────────────────────────────────────────


def test_adapter_is_a_base_event_stream_over_buffer():
    """适配器必须是框架的 BaseEventStream，且只接收项目缓冲一个协作者。"""
    import inspect

    from agno.os.event_streams.base import BaseEventStream

    assert issubclass(RedisBufferEventStream, BaseEventStream)
    stream = RedisBufferEventStream(_FakeRedisBuffer())
    assert isinstance(stream, BaseEventStream)
    # 订阅管理器已消除：构造函数不再有第二个形参
    assert list(inspect.signature(RedisBufferEventStream.__init__).parameters) == [
        "self",
        "buffer",
    ]


def test_add_event_stays_async_and_stamps_index():
    """写入必须走 add_event_async，并把序号回填到事件对象。"""

    async def _run() -> tuple[int, WorkflowCompletedEvent]:
        buffer = _FakeRedisBuffer()
        stream = RedisBufferEventStream(buffer)
        event = _completed_event()
        index = await stream.add_event(_RUN_ID, event)
        # 同步 add_event 一旦被调用，假缓冲会抛 AssertionError
        assert buffer.calls == [("add_event_async", 0)]
        return index, event

    index, event = asyncio.run(_run())
    assert index == 0
    assert event.event_index == 0


def test_state_methods_delegate_to_async_twins():
    """登记/状态/重开/清理/重开事件全部走异步孪生方法。"""

    async def _run() -> _FakeRedisBuffer:
        buffer = _FakeRedisBuffer()
        stream = RedisBufferEventStream(buffer)
        await stream.register_run(_RUN_ID, RunStatus.pending)
        await stream.set_run_status(_RUN_ID, RunStatus.running, generation=7)
        assert await stream.reopen_run(_RUN_ID, floor=41) is True
        await stream.reset_run_events(_RUN_ID)
        await stream.cleanup_run(_RUN_ID)
        assert await stream.get_run_status(_RUN_ID) == RunStatus.pending
        assert await stream.get_last_index(_RUN_ID) == -1
        assert await stream.get_event_count(_RUN_ID) == 0
        return buffer

    buffer = asyncio.run(_run())
    assert buffer.calls == [
        ("aregister_run", RunStatus.pending),
        ("aset_run_status", RunStatus.running),
        ("areopen_run", 41),
        ("areset_run_events", None),
        ("acleanup_run", None),
    ]


def test_complete_run_coerces_non_terminal_and_delegates_to_buffer():
    """非终态入参强制为 completed；状态与哨兵由缓冲的终态写入一次完成。"""

    async def _run() -> _FakeRedisBuffer:
        buffer = _FakeRedisBuffer()
        stream = RedisBufferEventStream(buffer)
        await stream.complete_run(_RUN_ID, RunStatus.running)
        return buffer

    buffer = asyncio.run(_run())
    assert buffer.status == RunStatus.completed
    assert buffer.calls == [("aset_run_completed", RunStatus.completed)]
    # 哨兵不再由订阅管理器单独写：终态写入自身即唤醒所有在线 tail
    assert buffer.sentinel_pending is True


def test_tail_replays_then_streams_live_with_dedup():
    """tail 回放后从回放游标续接实时事件；重叠序号去重，哨兵结束迭代。"""

    async def _run() -> tuple[list[tuple[int, str]], _FakeRedisBuffer]:
        buffer = _FakeRedisBuffer()
        stream = RedisBufferEventStream(buffer)
        buffer.status = RunStatus.running
        await stream.add_event(_RUN_ID, _completed_event("first"))
        # 回放快照之后写入：序号 0 与回放前缀重叠（必须丢弃），序号 1 是新事件
        buffer.push_live(_completed_event("dup"), index=0)
        buffer.push_live(_completed_event("live"), index=1)
        buffer.sentinel_pending = True

        collected: list[tuple[int, str]] = []
        async with asyncio.timeout(5):
            async for item in stream.tail(_RUN_ID):
                collected.append(item)
        return collected, buffer

    collected, buffer = asyncio.run(_run())
    # 回放一条 + 现场一条；重复序号 0 被去重
    assert [index for index, _ in collected] == [0, 1]
    assert "event: WorkflowCompleted" in collected[0][1]
    assert '"content":"live"' in collected[1][1]
    # 实时读取从回放游标（最后一条被扫描 entry）之后续接，而不是重扫 Stream
    assert buffer.batches == [("read", 0, 5000)]


def test_tail_ends_immediately_when_run_already_terminal():
    """run 已终态时（哨兵早于 tail 挂载）tail 仍必须结束，且补齐回放。"""

    async def _run() -> list[tuple[int, str]]:
        buffer = _FakeRedisBuffer()
        stream = RedisBufferEventStream(buffer)
        await stream.add_event(_RUN_ID, _completed_event("first"))
        buffer.status = RunStatus.completed

        collected: list[tuple[int, str]] = []
        async with asyncio.timeout(5):
            async for item in stream.tail(_RUN_ID):
                collected.append(item)
        return collected

    collected = asyncio.run(_run())
    assert len(collected) == 1
    assert "event: WorkflowCompleted" in collected[0][1]


def test_tail_closes_when_producer_settles_without_sentinel():
    """空闲探测到 run 已终态但没写哨兵 → tail 收尾（生产者异常退出）。"""

    async def _run() -> list[tuple[int, str]]:
        buffer = _FakeRedisBuffer()
        stream = RedisBufferEventStream(buffer)
        buffer.status = RunStatus.running
        await stream.add_event(_RUN_ID, _completed_event("first"))

        async def _settle() -> None:
            await asyncio.sleep(0.05)
            buffer.status = RunStatus.cancelled

        settler = asyncio.create_task(_settle())
        collected: list[tuple[int, str]] = []
        async with asyncio.timeout(5):
            async for item in stream.tail(_RUN_ID):
                collected.append(item)
        await settler
        return collected

    collected = asyncio.run(_run())
    assert [index for index, _ in collected] == [0]


def test_tail_closes_when_run_status_expired():
    """run 状态被 TTL 清理（状态未知）时 tail 收尾，不再无限阻塞。"""

    async def _run() -> list[tuple[int, str]]:
        buffer = _FakeRedisBuffer()
        stream = RedisBufferEventStream(buffer)
        buffer.status = RunStatus.running

        async def _expire() -> None:
            await asyncio.sleep(0.05)
            buffer.status = None

        expirer = asyncio.create_task(_expire())
        collected: list[tuple[int, str]] = []
        async with asyncio.timeout(5):
            async for item in stream.tail(_RUN_ID):
                collected.append(item)
        await expirer
        return collected

    collected = asyncio.run(_run())
    assert collected == []


# ──────────────────────────────────────────────────────────────────────
# 框架原生 /resume 生成器 × 适配器
# ──────────────────────────────────────────────────────────────────────


@pytest.fixture(name="install_stream")
def install_stream_fixture(monkeypatch: pytest.MonkeyPatch):
    """把适配器安装为全局事件流（等价生产上 AgentOS(event_stream=...) 的产物）。"""
    import agno.os.event_streams as event_streams

    def _install(stream: Any) -> None:
        monkeypatch.setattr(event_streams, "_event_stream", stream, raising=False)
        monkeypatch.setattr(
            event_streams, "_event_stream_explicitly_set", True, raising=False
        )

    return _install


def _collect(stream: Any) -> list[str]:
    async def _run() -> list[str]:
        return [frame async for frame in stream]

    return asyncio.run(_run())


def test_native_resume_replays_from_adapter(install_stream):
    """PATH 2：run 已终态 → 原生 /resume 从适配器回放缓冲事件。"""
    import agno.os.routers.workflows.router as workflows_router

    async def _seed() -> RedisBufferEventStream:
        buffer = _FakeRedisBuffer()
        stream = RedisBufferEventStream(buffer)
        await stream.add_event(_RUN_ID, _completed_event("from-buffer"))
        buffer.status = RunStatus.completed
        return stream

    stream = asyncio.run(_seed())
    install_stream(stream)

    frames = _collect(
        workflows_router._resume_stream_generator(
            workflow=None,
            run_id=_RUN_ID,
            last_event_index=None,
            session_id=None,
        )
    )

    assert any(frame.startswith("event: replay") for frame in frames)
    assert any("event: WorkflowCompleted" in frame for frame in frames)
    assert any("from-buffer" in frame for frame in frames)


def test_native_resume_falls_back_to_db_and_honors_stored_index(install_stream):
    """PATH 3：缓冲无该 run → DB 回放按事件上的 event_index 截断（不按位置重编号）。"""
    import agno.os.routers.workflows.router as workflows_router

    class _FakeRunOutput:
        def __init__(self) -> None:
            self.status = RunStatus.completed
            # 事件带真实序号且存在空洞（1 缺失），用于证明按序号而非位置截断。
            self.events = []
            for index, content in ((0, "kept-out"), (2, "kept-in")):
                event = _completed_event(content)
                event.event_index = index
                self.events.append(event)

    class _FakeWorkflow:
        async def aget_run_output(self, run_id=None, session_id=None, user_id=None):
            return _FakeRunOutput()

    buffer = _FakeRedisBuffer()
    # 缓冲里没有该 run（status 为 None）→ 走 DB 回退
    install_stream(RedisBufferEventStream(buffer))

    frames = _collect(
        workflows_router._resume_stream_generator(
            workflow=_FakeWorkflow(),
            run_id=_RUN_ID,
            last_event_index=0,
            session_id="session-1",
        )
    )

    body = "\n".join(frames)
    assert "kept-in" in body
    assert "kept-out" not in body, "floor 之前的存储事件不应回放"
    assert '"event_index":2' in body, "必须沿用事件上的真实序号，而非按位置重编号"


# ──────────────────────────────────────────────────────────────────────
# 项目门面：utils.event_stream
# ──────────────────────────────────────────────────────────────────────


def test_complete_run_forwards_paused_retention_to_buffer():
    """适配器把项目扩展的 paused retention 透传给缓冲的异步终态方法。"""

    async def _run() -> _FakeRedisBuffer:
        buffer = _FakeRedisBuffer()
        stream = RedisBufferEventStream(buffer)
        await stream.complete_run(_RUN_ID, RunStatus.paused, retention=7200)
        return buffer

    buffer = asyncio.run(_run())
    assert buffer.calls == [("aset_run_completed", RunStatus.paused)]
    assert buffer.retentions == [7200]
    assert buffer.status == RunStatus.paused


class _FakeMemoryBuffer:
    """内存事件流的缓冲替身：只暴露同步状态方法（框架默认实现的契约）。"""

    def __init__(self) -> None:
        self.completed: list[tuple[str, RunStatus]] = []

    def set_run_completed(self, run_id: str, status: RunStatus) -> None:
        self.completed.append((run_id, status))


class _FakeMemorySubscribers:
    """内存订阅管理器替身：只需 ``complete``。"""

    def __init__(self) -> None:
        self.completed: list[str] = []

    async def complete(self, run_id: str) -> None:
        self.completed.append(run_id)


def test_acomplete_run_facade_dispatches_retention_by_capability(install_stream):
    """门面分派：Redis 适配器收到 retention；内存实现无 TTL，忽略该参数而非报错。"""
    from agno.os.event_streams import InMemoryEventStream

    from utils.event_stream import acomplete_run, get_run_event_stream

    redis_buffer = _FakeRedisBuffer()
    redis_stream = RedisBufferEventStream(redis_buffer)
    install_stream(redis_stream)
    assert get_run_event_stream() is redis_stream

    asyncio.run(acomplete_run(_RUN_ID, RunStatus.paused, retention=7200))
    assert redis_buffer.retentions == [7200]

    memory_buffer = _FakeMemoryBuffer()
    memory_subscribers = _FakeMemorySubscribers()
    install_stream(InMemoryEventStream(memory_buffer, memory_subscribers))

    asyncio.run(acomplete_run(_RUN_ID, RunStatus.paused, retention=7200))
    assert memory_buffer.completed == [(_RUN_ID, RunStatus.paused)]
    assert memory_subscribers.completed == [_RUN_ID]


# ──────────────────────────────────────────────────────────────────────
# 工厂 build_redis_event_stream（AgentOS(event_stream=...) 的入参来源）
# ──────────────────────────────────────────────────────────────────────


def test_build_returns_none_without_redis_url(monkeypatch: pytest.MonkeyPatch) -> None:
    """未配置 EVENT_BUFFER_REDIS_URL：返回 None，框架保持内存事件流。"""
    from configuration import get_active_config

    from redis_event_stream import build_redis_event_stream

    monkeypatch.setattr(get_active_config(), "event_buffer_redis_url", None)
    assert build_redis_event_stream() is None


def test_build_returns_none_when_buffer_creation_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """缓冲构造失败（URL 非法等）只告警降级，不把异常抛给启动流程。"""
    import redis_event_buffer
    from configuration import get_active_config

    from redis_event_stream import build_redis_event_stream

    monkeypatch.setattr(
        get_active_config(), "event_buffer_redis_url", "redis://cache:6379/0"
    )

    def _boom(*args: Any, **kwargs: Any):
        raise ValueError("bad url")

    monkeypatch.setattr(redis_event_buffer, "create_redis_event_buffer", _boom)
    assert build_redis_event_stream() is None


def test_build_wraps_buffer_with_configured_options(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """配置了 URL：按配置的 cluster / 单事件体积上限构造缓冲，并包成适配器。"""
    import redis_event_buffer
    from configuration import get_active_config

    from redis_event_stream import build_redis_event_stream

    seen: dict[str, Any] = {}
    fake_buffer = _FakeRedisBuffer()

    def _create(redis_url: str, cluster_mode: bool = False, max_event_bytes: int = 0):
        seen.update(
            redis_url=redis_url,
            cluster_mode=cluster_mode,
            max_event_bytes=max_event_bytes,
        )
        return fake_buffer

    monkeypatch.setattr(
        get_active_config(), "event_buffer_redis_url", "redis://cache:6379/0"
    )
    monkeypatch.setattr(get_active_config(), "event_buffer_redis_cluster", False)
    monkeypatch.setattr(get_active_config(), "event_buffer_max_event_bytes", 4096)
    monkeypatch.setattr(redis_event_buffer, "create_redis_event_buffer", _create)

    stream = build_redis_event_stream()
    assert isinstance(stream, RedisBufferEventStream)
    assert stream._buffer is fake_buffer
    assert seen == {
        "redis_url": "redis://cache:6379/0",
        "cluster_mode": False,
        "max_event_bytes": 4096,
    }
