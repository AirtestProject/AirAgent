# coding=utf-8
"""分页流式回放（``aiter_replay_pages``）与 ``/resume`` 生成器的测试。

覆盖：

1. 读一页发一页：拿到第 N 页前只发生 N 次 XRANGE，不会先读完整个 Stream；
2. 跨页的内容增量合并：内容按序拼接不丢，``event_index`` 取段内最后一条；
3. 客户端游标落在多页中间时只回放未收到的部分；
4. 哨兵 entry 被跳过（哨兵带 idx/data，删除判定用例会失败）；
5. 公共上下文快照按页合并回事件；
6. 包装器 ``session_id`` 跨页沿用上一页的非空值；
7. ``aget_events`` 与各页结果一致，且返回类型 / ``len()`` 语义不变；
8. 无异步客户端时退回同步 ``get_events``；
9. Redis 中途报错时保留已产出的页，不抛异常；
10. ``/resume`` 生成器先发 ``catch_up`` 再惰性读取第一页；
11. 已结束的 run 先发 ``replay`` 元事件再逐页回放；
12. 订阅后复查到 run 已结束：排空后返回，不进入实时循环；
13. 实时队列按 ``event_index`` 去重。
"""

from __future__ import annotations

import json
import os
import sys

import pytest

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from agno.run.agent import RunContentEvent, RunEvent  # noqa: E402
from agno.run.base import RunStatus  # noqa: E402

import redis_event_buffer as reb  # noqa: E402


# ──────────────────────────────────────────────────────────────────────
# 事件与假 Stream
# ──────────────────────────────────────────────────────────────────────


def _content_event(
    idx: int, text: str, session_id: str | None = "session-1"
) -> RunContentEvent:
    """构造一条可以写入假 Stream 的 RunContent 事件。"""
    return RunContentEvent(
        event=RunEvent.run_content.value,
        content=text,
        content_type="str",
        run_id="run-1",
        agent_id="worker-1",
        agent_name="数字员工1",
        session_id=session_id,
        workflow_run_id="wf-1",
        created_at=1_700_000_000 + idx,
    )


def _entry(idx: int, event) -> tuple[bytes, dict]:
    """构造一条 Stream entry（字段模拟 redis-py 的 bytes 返回）。"""
    data = reb._alias_keys(event.to_dict())
    fields = {
        b"idx": str(idx).encode(),
        b"kind": b"agent",
        b"data": json.dumps(data, separators=(",", ":"), ensure_ascii=False).encode(),
    }
    return (f"{idx + 1}-0".encode(), fields)


def _sentinel_entry() -> tuple[bytes, dict]:
    """构造哨兵 entry。带 ``idx`` / ``data``：删掉哨兵判定时它会被当成普通事件。"""
    data = reb._alias_keys(_content_event(9999, "SENTINEL").to_dict())
    return (
        b"99999-0",
        {
            b"kind": b"__sentinel__",
            b"idx": b"9999",
            b"data": json.dumps(
                data, separators=(",", ":"), ensure_ascii=False
            ).encode(),
        },
    )


def _as_str(v):
    return v.decode() if isinstance(v, bytes) else v


class _FakeStream:
    """假 Stream 的公共部分：游标推进、上下文快照读取。"""

    def __init__(self, entries: list[tuple[bytes, dict]], contexts: dict | None = None):
        self.entries = entries
        self.contexts = contexts or {}

    def _start_after(self, cursor: str) -> int:
        if cursor in ("-", None):
            return 0
        target = cursor[1:] if cursor.startswith("(") else cursor
        for i, (msg_id, _fields) in enumerate(self.entries):
            if msg_id.decode() == target:
                return i + 1
        return len(self.entries)

    def _slice(self, cursor: str, count: int):
        start = self._start_after(cursor)
        return self.entries[start : start + count]

    def hmget(self, key, fields):
        return [self._ctx_bytes(f) for f in fields]

    def hget(self, key, field):
        return self._ctx_bytes(field)

    def _ctx_bytes(self, field):
        """上下文快照在 Redis 里是 JSON 字符串（bytes）；未命中返回 None。"""
        value = self.contexts.get(_as_str(field))
        if value is None:
            return None
        return json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode()


class _FakeAsyncRedis(_FakeStream):
    """异步客户端；``fail_on_call`` 用于模拟第 N 次 XRANGE 报错。"""

    def __init__(
        self,
        entries: list[tuple[bytes, dict]],
        contexts: dict | None = None,
        fail_on_call: int | None = None,
    ):
        super().__init__(entries, contexts)
        self.xrange_calls: list[tuple[str, int]] = []
        self.fail_on_call = fail_on_call

    async def xrange(self, key, min="-", count=1000):
        self.xrange_calls.append((min, count))
        if self.fail_on_call is not None and len(self.xrange_calls) == self.fail_on_call:
            raise RuntimeError("redis down")
        return self._slice(min, count)

    async def hmget(self, key, fields):
        return super().hmget(key, fields)

    async def hget(self, key, field):
        return super().hget(key, field)


class _FakeSyncRedis(_FakeStream):
    """同步客户端：仅用于 ``self.ar is None`` 的降级路径。"""

    def xrange(self, key, min="-", count=1000):
        return self._slice(min, count)


def _make_buffer(
    entries: list[tuple[bytes, dict]],
    contexts: dict | None = None,
    *,
    use_async: bool = True,
    fail_on_call: int | None = None,
):
    """绕过 __init__ 构造最小 buffer（参考 test_redis_event_buffer_ttl_refresh）。"""
    buf = object.__new__(reb.RedisEventsBuffer)
    if use_async:
        buf.ar = _FakeAsyncRedis(entries, contexts, fail_on_call=fail_on_call)
        buf.r = None
    else:
        buf.ar = None
        buf.r = _FakeSyncRedis(entries, contexts)
    return buf


def _flatten_pages(pages) -> list[tuple[int, object]]:
    out: list[tuple[int, object]] = []
    for page in pages:
        out.extend(page)
    return out


def _payload_text(wrapper) -> str:
    return "".join(d.get("content") or "" for d in wrapper.to_dict()["payload"])


# ──────────────────────────────────────────────────────────────────────
# 1. 读一页发一页
# ──────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_pages_are_yielded_lazily_one_read_per_page():
    """拿到第 N 页前只发生 N 次 XRANGE，不会预先读完整个 Stream。"""
    entries = [_entry(i, _content_event(i, "x")) for i in range(2500)]
    buf = _make_buffer(entries)
    agen = buf.aiter_replay_pages("run-1", page_size=1000)

    first = await agen.__anext__()
    assert len(buf.ar.xrange_calls) == 1
    assert first

    second = await agen.__anext__()
    assert len(buf.ar.xrange_calls) == 2

    third = await agen.__anext__()
    assert len(buf.ar.xrange_calls) == 3

    # 读完 2500 条后，第 3 页不足 page_size，生成器结束
    with pytest.raises(StopAsyncIteration):
        await agen.__anext__()
    assert len(buf.ar.xrange_calls) == 3
    assert first and second and third


# ──────────────────────────────────────────────────────────────────────
# 2. 跨页内容合并不丢
# ──────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_content_across_page_boundary_is_preserved():
    """跨页的连续内容按序拼接，最后一条的 event_index 指向最后一条原始事件。"""
    entries = [_entry(i, _content_event(i, f"{i},")) for i in range(2500)]
    buf = _make_buffer(entries)

    pages = [page async for page in buf.aiter_replay_pages("run-1", page_size=1000)]
    flat = _flatten_pages(pages)

    expected_text = "".join(f"{i}," for i in range(2500))
    actual_text = "".join(_payload_text(w) for _, w in flat)
    assert actual_text == expected_text

    # 每页最后一条回放事件的 event_index 仍是该页最后一条原始事件的序号
    assert flat[-1][0] == 2499
    assert [idx for idx, _ in flat] == sorted(idx for idx, _ in flat)

    # 内容被 _MAX_MERGE_CONTENT_EVENT_BATCH_SIZE 切成多段，但段数远少于 2500
    assert len(flat) < 2500


# ──────────────────────────────────────────────────────────────────────
# 3. 客户端游标落在多页中间
# ──────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_cursor_in_middle_of_multi_page_stream():
    entries = [_entry(i, _content_event(i, f"{i},")) for i in range(2500)]
    buf = _make_buffer(entries)

    flat = _flatten_pages(
        [
            page
            async for page in buf.aiter_replay_pages(
                "run-1", last_event_index=1499
            )
        ]
    )

    text = "".join(_payload_text(w) for _, w in flat)
    assert text == "".join(f"{i}," for i in range(1500, 2500))
    assert flat[-1][0] == 2499
    # 游标仍在第 2 页：要读 3 页（前两页含被跳过的前缀）
    assert len(buf.ar.xrange_calls) == 3


# ──────────────────────────────────────────────────────────────────────
# 4. 哨兵 entry
# ──────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_sentinel_entries_are_skipped():
    entries = [_entry(i, _content_event(i, f"{i},")) for i in range(10)]
    entries.insert(5, _sentinel_entry())
    buf = _make_buffer(entries)

    flat = _flatten_pages([page async for page in buf.aiter_replay_pages("run-1")])
    text = "".join(_payload_text(w) for _, w in flat)
    assert text == "".join(f"{i}," for i in range(10))
    assert "SENTINEL" not in text


# ──────────────────────────────────────────────────────────────────────
# 5. 公共上下文快照合并回事件
# ──────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_context_snapshot_is_merged_back_per_page():
    """写入时抽到 ctx:<hash> 的身份字段，回放时按页预取并合并回事件。"""
    event = _content_event(0, "a")
    data = event.to_dict()
    ctx = reb._extract_context(data)
    data = reb._strip_context(data, ctx)
    entry = (
        b"1-0",
        {
            b"idx": b"0",
            b"kind": b"agent",
            b"data": json.dumps(
                reb._alias_keys(data), separators=(",", ":"), ensure_ascii=False
            ).encode(),
            b"ctx": b"ctx-1",
        },
    )
    buf = _make_buffer([entry], contexts={"ctx-1": ctx})

    flat = _flatten_pages([page async for page in buf.aiter_replay_pages("run-1")])
    payload = flat[0][1].to_dict()["payload"][0]

    assert payload.get("run_id") == "run-1"
    assert payload.get("agent_name") == "数字员工1"
    assert payload.get("workflow_run_id") == "wf-1"


# ──────────────────────────────────────────────────────────────────────
# 6. 包装器 session_id 跨页沿用
# ──────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_wrapper_session_id_falls_back_to_previous_page():
    """第 2 页事件不带 session_id 时，沿用第 1 页的值，不输出空串。"""
    entries = [_entry(i, _content_event(i, "x")) for i in range(1000)]
    entries.append(
        (b"1001-0", _entry(1000, _content_event(1000, "y", session_id=None))[1])
    )
    buf = _make_buffer(entries)

    pages = [page async for page in buf.aiter_replay_pages("run-1", page_size=1000)]
    assert len(pages) == 2

    second_payload = pages[1][0][1].to_dict()
    assert second_payload["session_id"] == "session-1"


# ──────────────────────────────────────────────────────────────────────
# 7. aget_events 语义
# ──────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_aget_events_type_and_payload_count_semantics():
    entries = [_entry(i, _content_event(i, f"{i},")) for i in range(2500)]
    buf = _make_buffer(entries)

    paged = _flatten_pages([page async for page in buf.aiter_replay_pages("run-1")])
    whole = await buf.aget_events("run-1")

    assert isinstance(whole, reb._PackedEventList)
    # len() 语义是"payload 里原始回放条目数"，不是包装器个数
    assert len(whole) == sum(
        len(w.to_dict()["payload"]) for _, w in list(whole)
    )
    # 分页打包在页边界切段，包装器边界与一次性回放不同（见 aiter_replay_pages
    # 的"合并边界"说明）：比较"覆盖的最后一条序号"与按序拼接的完整内容即可。
    assert [idx for idx, _ in list(whole)][-1] == 2499
    assert [idx for idx, _ in paged][-1] == 2499
    assert len(paged) >= 3  # 2500 条按 1000/页：至少 3 个包装器
    assert "".join(_payload_text(w) for _, w in list(whole)) == "".join(
        _payload_text(w) for _, w in paged
    )


# ──────────────────────────────────────────────────────────────────────
# 8. 无异步客户端时退回同步读取
# ──────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_sync_fallback_when_async_client_missing():
    entries = [_entry(i, _content_event(i, f"{i},")) for i in range(10)]
    buf = _make_buffer(entries, use_async=False)

    pages = [page async for page in buf.aiter_replay_pages("run-1")]
    assert len(pages) == 1
    text = "".join(_payload_text(w) for _, w in _flatten_pages(pages))
    assert text == "".join(f"{i}," for i in range(10))


# ──────────────────────────────────────────────────────────────────────
# 9. Redis 中途报错：保留已产出的页
# ──────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_redis_error_mid_replay_keeps_delivered_pages():
    entries = [_entry(i, _content_event(i, f"{i},")) for i in range(2500)]
    buf = _make_buffer(entries, fail_on_call=2)

    pages = [page async for page in buf.aiter_replay_pages("run-1", page_size=1000)]

    assert len(pages) == 1
    text = "".join(_payload_text(w) for _, w in _flatten_pages(pages))
    assert text == "".join(f"{i}," for i in range(1000))


# ──────────────────────────────────────────────────────────────────────
# 生成器测试辅助
# ──────────────────────────────────────────────────────────────────────


class _FakeQueue:
    """按顺序返回预设项；耗尽后返回 None 哨兵。"""

    def __init__(self, items=None):
        self._items = list(items or [])
        self.get_calls = 0

    async def get(self):
        self.get_calls += 1
        if self._items:
            return self._items.pop(0)
        return None


class _FakeSseManager:
    def __init__(self, queue: _FakeQueue):
        self.queue = queue

    def subscribe(self, run_id):
        return self.queue

    def unsubscribe(self, run_id, queue):
        return None


class _FakeBuffer:
    """记录分页读取次数的最小 buffer。

    ``aiter_replay_pages`` 按 ``last_event_index`` 跳过整页（页内最后一个 idx
    小于下界），用于验证分页回放与实时去重分支。
    """

    def __init__(self, pages, statuses=(RunStatus.running,), count=3):
        self._pages = pages
        self._statuses = list(statuses)
        self._count = count
        self.page_calls = 0

    def get_run_status(self, run_id):
        if len(self._statuses) > 1:
            return self._statuses.pop(0)
        return self._statuses[0]

    def get_event_count(self, run_id):
        return self._count

    def get_last_index(self, run_id):
        return self._count - 1

    async def aiter_replay_pages(self, run_id, last_event_index=None):
        lower = (last_event_index + 1) if last_event_index is not None else 0
        for page in self._pages:
            if not page or page[-1][0] < lower:
                continue
            self.page_calls += 1
            yield page


class _FakeEventStream:
    """最小事件流替身：分页回放委托给 buffer，实时 tail 从队列取事件。

    agno 3.1.2 的 ``/resume`` 生成器只认 ``get_event_stream()``；实时事件的
    "按 event_index 去重"责任在事件流实现（本项目适配器），故由本替身的 ``tail``
    承担，测试据此断言生成器只负责转发。
    """

    def __init__(self, buffer: _FakeBuffer, queue: _FakeQueue) -> None:
        self.buffer = buffer
        self.queue = queue
        self.tail_calls: list = []

    async def get_run_status(self, run_id):
        return self.buffer.get_run_status(run_id)

    async def get_event_count(self, run_id):
        return self.buffer.get_event_count(run_id)

    async def aiter_replay_pages(self, run_id, last_event_index=None):
        async for page in self.buffer.aiter_replay_pages(
            run_id, last_event_index=last_event_index
        ):
            yield page

    async def tail(self, run_id, last_event_index=None):
        self.tail_calls.append(last_event_index)
        floor = last_event_index
        while True:
            item = await self.queue.get()
            if item is None:
                return
            idx, data = item
            if floor is not None and idx <= floor:
                continue
            floor = idx
            yield item


def _install_patched_generator(monkeypatch, buffer, queue: _FakeQueue):
    """安装假事件流并把生成器替换为待测实现；同时登记恢复原实现。"""
    import agno.os.event_streams as event_streams
    from agno.os.routers.workflows import router as workflows_router

    import agno_monkey_patch as amp

    stream = _FakeEventStream(buffer, queue)
    event_streams.set_event_stream(stream)

    # 先登记"原实现"，测试结束由 monkeypatch 恢复，避免污染其它用例。
    original = workflows_router._resume_stream_generator
    monkeypatch.setattr(workflows_router, "_resume_stream_generator", original)
    amp._patch_workflows_resume_generator()
    return workflows_router._resume_stream_generator, stream


def _wrapper(text: str) -> reb._ReplayEventsWrapper:
    return reb._ReplayEventsWrapper(
        payload=[{"event": "RunContent", "content": text}],
        session_id="session-1",
        created_at=1,
    )


# ──────────────────────────────────────────────────────────────────────
# 10. 运行中：先 catch_up，再惰性读页
# ──────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_resume_generator_yields_catch_up_before_first_page(monkeypatch):
    queue = _FakeQueue()
    fake_buffer = _FakeBuffer(pages=[[(2, _wrapper("hi"))]])
    generator, stream = _install_patched_generator(monkeypatch, fake_buffer, queue)

    gen = generator(object(), "run-1", None, "session-1", user_id=None)

    first = await gen.__anext__()
    assert "event: catch_up" in first
    # 判定"是否有未收到的事件"需要先取一页（有界：只一页，不是全量）。
    assert fake_buffer.page_calls == 1

    second = await gen.__anext__()
    assert "event: replay_events" in second
    assert "hi" in second

    third = await gen.__anext__()
    assert "event: subscribed" in third

    with pytest.raises(StopAsyncIteration):
        await gen.__anext__()
    # 队列为空时 tail 立即结束（实时事件由事件流 tail 负责）。
    assert stream.tail_calls == [2]


# ──────────────────────────────────────────────────────────────────────
# 11. 已结束：先 replay 元事件，再逐页
# ──────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_resume_generator_finished_run_replays_page_by_page(monkeypatch):
    queue = _FakeQueue()
    fake_buffer = _FakeBuffer(
        pages=[[(1, _wrapper("a"))], [(2, _wrapper("b"))]],
        statuses=(RunStatus.completed,),
        count=3,
    )
    generator, _stream = _install_patched_generator(monkeypatch, fake_buffer, queue)

    gen = generator(object(), "run-1", None, "session-1", user_id=None)

    first = await gen.__anext__()
    assert "event: replay" in first
    assert '"total_events_estimated": true' in first
    assert '"count_unit": "raw_events"' in first
    assert fake_buffer.page_calls == 0

    second = await gen.__anext__()
    assert "event: replay_events" in second
    assert fake_buffer.page_calls == 1

    third = await gen.__anext__()
    assert "event: replay_events" in third
    assert fake_buffer.page_calls == 2

    with pytest.raises(StopAsyncIteration):
        await gen.__anext__()


# ──────────────────────────────────────────────────────────────────────
# 12. 订阅后 tail 立即结束：生成器不进入心跳循环
# ──────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_resume_generator_ends_when_tail_returns(monkeypatch):
    queue = _FakeQueue()
    fake_buffer = _FakeBuffer(
        pages=[[(1, _wrapper("a"))], [(2, _wrapper("b"))]],
        statuses=(RunStatus.running,),
        count=3,
    )
    generator, stream = _install_patched_generator(monkeypatch, fake_buffer, queue)

    gen = generator(object(), "run-1", None, "session-1", user_id=None)
    outputs = []
    with pytest.raises(StopAsyncIteration):
        while True:
            outputs.append(await gen.__anext__())

    assert sum("event: replay_events" in item for item in outputs) == 2
    assert sum("event: subscribed" in item for item in outputs) == 1
    assert fake_buffer.page_calls == 2
    # 终态由事件流 tail 判定（本项目适配器在 tail 内做）；生成器只负责把 tail
    # 产出转发出去，tail 返回后不再空转。
    assert stream.tail_calls == [2]


# ──────────────────────────────────────────────────────────────────────
# 13. 实时事件按顺序转发（序号去重由事件流 tail 负责）
# ──────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_resume_generator_forwards_live_events_in_order(monkeypatch):
    queue = _FakeQueue(items=[(1, "data: dup\n\n"), (2, "data: new\n\n")])
    fake_buffer = _FakeBuffer(pages=[[(1, _wrapper("a"))]], count=3)
    generator, stream = _install_patched_generator(monkeypatch, fake_buffer, queue)

    gen = generator(object(), "run-1", None, "session-1", user_id=None)
    outputs = []
    with pytest.raises(StopAsyncIteration):
        while True:
            outputs.append(await gen.__anext__())

    # tail 从"回放最后一条序号"起读，序号 <= 1 的重复事件由 tail 丢弃；
    # 生成器按 tail 产出原样转发。去重本身在 tests/test_redis_buffer_event_stream.py
    # 覆盖（tail 语义属事件流实现）。
    assert "data: new\n\n" in outputs
    assert "data: dup\n\n" not in outputs
    assert stream.tail_calls == [1]
