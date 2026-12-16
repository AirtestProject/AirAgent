# coding=utf-8
"""``acoalesce_content_events`` 包装器单测（异步）。

覆盖：屏障冲刷顺序、超时信号冲刷、队列满时超时信号退化为待冲刷标记、源结束冲刷、
源异常传播、消费者提前 ``aclose`` 后无残留任务与定时器、流内 ContextVar 语义、
开关关闭时直通。
"""

from __future__ import annotations

import asyncio
import contextvars
import os
import sys
from typing import Any, AsyncIterator, List

import pytest
from agno.run.agent import RunContentEvent, ToolCallStartedEvent

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from workflow.content_event_coalescer import (  # noqa: E402
    ContentEventCoalescer,
    FlushWindow,
    acoalesce_content_events,
    aclose_live_content_stream,
    wrap_live_content_events,
)


def agent_content(content=None, reasoning=None) -> RunContentEvent:
    """构造 Agent 流内容增量事件。"""
    return RunContentEvent(
        run_id="run-1",
        agent_id="agent-1",
        step_id="step-1",
        content=content,
        reasoning_content=reasoning,
    )


def tool_call_event() -> ToolCallStartedEvent:
    """构造不可合并的非内容事件。"""
    return ToolCallStartedEvent(run_id="run-1", agent_id="agent-1", tool=None)


def text_of(event: Any) -> str:
    """取事件文本（非内容事件返回空串）。"""
    return event.content or ""


async def collect(stream: AsyncIterator[Any]) -> List[Any]:
    """把异步流收成列表。"""
    return [item async for item in stream]


async def source_of(*events: Any) -> AsyncIterator[Any]:
    """把给定事件包装成异步生成器。"""
    for event in events:
        yield event


@pytest.mark.asyncio
async def test_barrier_flush_before_non_coalescable_event() -> None:
    """不可合并事件到达前先冲刷待写段，顺序不变。"""
    coalescer = ContentEventCoalescer(max_events=5, window_ms=30)
    source = source_of(
        agent_content("A"),
        agent_content("B"),
        tool_call_event(),
        agent_content("C"),
    )

    outputs = await collect(acoalesce_content_events(source, coalescer))

    assert [type(item) for item in outputs] == [RunContentEvent, ToolCallStartedEvent, RunContentEvent]
    assert [text_of(item) for item in outputs] == ["AB", "", "C"]
    assert coalescer.stats.raw_events == 3
    assert coalescer.stats.flush_reasons["barrier"] == 1
    assert coalescer.stats.flush_reasons["stream_end"] == 1


@pytest.mark.asyncio
async def test_timeout_signal_flushes_without_touching_source() -> None:
    """窗口超时由独立定时信号触发冲刷，上游读取不被取消或重启。"""
    coalescer = ContentEventCoalescer(max_events=5, window_ms=10)

    async def source() -> AsyncIterator[Any]:
        yield agent_content("A")
        # 先确认消费者已把 A 入段：慢机器上否则 A、B 可能落在同一窗口内。
        while coalescer.window_id is None:
            await asyncio.sleep(0)
        await asyncio.sleep(0.05)
        yield agent_content("B")

    outputs = await collect(acoalesce_content_events(source(), coalescer))

    # A 在 10 毫秒窗口到期时被冲刷，B 属于新段。
    assert [text_of(item) for item in outputs] == ["A", "B"]
    assert coalescer.stats.window_timeouts == 1


@pytest.mark.asyncio
async def test_queue_full_timeout_signal_degrades_to_pending_flush(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """队列满导致超时信号无法入队时，退化为待冲刷标记，下一次取到消息后补做冲刷。"""
    coalescer = ContentEventCoalescer(max_events=5, window_ms=10)
    dropped: dict[str, bool] = {}

    original_put_nowait = asyncio.Queue.put_nowait

    def flaky_put_nowait(self: asyncio.Queue, item: Any) -> None:
        # 只让第一条窗口超时信号“撞上”满队列。
        if isinstance(item[1], FlushWindow) and not dropped.get("done"):
            dropped["done"] = True
            raise asyncio.QueueFull
        original_put_nowait(self, item)

    monkeypatch.setattr(asyncio.Queue, "put_nowait", flaky_put_nowait)

    async def source() -> AsyncIterator[Any]:
        yield agent_content("A")
        while coalescer.window_id is None:
            await asyncio.sleep(0)
        await asyncio.sleep(0.05)
        yield agent_content("B")

    outputs = await collect(acoalesce_content_events(source(), coalescer))

    assert dropped.get("done") is True
    # 没有待冲刷标记时 A 与 B 会合并为 "AB"；有标记时 A 先被超时冲刷。
    assert [text_of(item) for item in outputs] == ["A", "B"]


@pytest.mark.asyncio
async def test_stream_end_flushes_pending_segment() -> None:
    """源结束前冲刷待写段，段内容不丢失。"""
    coalescer = ContentEventCoalescer()
    source = source_of(agent_content("A"), agent_content("B"))

    outputs = await collect(acoalesce_content_events(source, coalescer))

    assert [text_of(item) for item in outputs] == ["AB"]
    assert coalescer.stats.flush_reasons["stream_end"] == 1


@pytest.mark.asyncio
async def test_source_error_flushes_then_propagates() -> None:
    """源异常时先冲刷待写段，再把异常交给调用方（不改变既有异常链）。"""
    coalescer = ContentEventCoalescer()

    async def source() -> AsyncIterator[Any]:
        yield agent_content("A")
        raise ValueError("source boom")

    stream = acoalesce_content_events(source(), coalescer)
    received: List[Any] = []
    with pytest.raises(ValueError, match="source boom"):
        async for item in stream:
            received.append(item)

    assert [text_of(item) for item in received] == ["A"]
    assert coalescer.stats.flush_reasons["stream_error"] == 1
    assert coalescer.window_id is None


@pytest.mark.asyncio
async def test_early_aclose_leaves_no_pump_task_or_timer() -> None:
    """消费者提前关闭后不残留抽水泵任务与定时器。"""
    coalescer = ContentEventCoalescer(max_events=5, window_ms=30)
    task_count_before = len(asyncio.all_tasks())

    async def source() -> AsyncIterator[Any]:
        for index in range(50):
            yield agent_content(str(index))
            await asyncio.sleep(0)

    stream = acoalesce_content_events(source(), coalescer)
    first = await stream.__anext__()
    assert text_of(first) == "01234"

    await stream.aclose()

    # 定时器与抽水泵都已清掉：窗口关闭，任务数回到调用前水平。
    assert coalescer.window_id is None
    assert len(asyncio.all_tasks()) == task_count_before
    # 关闭后再取事件只会立即结束（生成器已关闭）。
    with pytest.raises(StopAsyncIteration):
        await stream.__anext__()


@pytest.mark.asyncio
async def test_stream_contextvar_updates_return_after_close() -> None:
    """源流跨读取的上下文一致，且结束后把更新回传给后续步骤。"""
    scope_var: contextvars.ContextVar[str | None] = contextvars.ContextVar("coalesce_test_scope", default=None)

    async def source() -> AsyncIterator[Any]:
        for index in range(3):
            scope_var.set(f"scope-{index}")
            await asyncio.sleep(0)
            # 跨读取读回：每次读取新建任务时这里会读到 None。
            assert scope_var.get() == f"scope-{index}"
            yield agent_content(str(index))

    coalescer = ContentEventCoalescer()
    outputs = await collect(acoalesce_content_events(source(), coalescer))

    assert [text_of(item) for item in outputs] == ["012"]
    assert scope_var.get() == "scope-2"


@pytest.mark.asyncio
async def test_enabled_wrapper_keeps_single_event_identity() -> None:
    """单条段输出同一对象：未合并事件与引入本能力前完全一致。"""
    coalescer = ContentEventCoalescer()
    event = agent_content("solo")

    outputs = await collect(acoalesce_content_events(source_of(event), coalescer))

    assert outputs == [event]
    assert outputs[0] is event


@pytest.mark.asyncio
async def test_disabled_wrapper_returns_source_unchanged() -> None:
    """开关关闭时不包装：原样返回源流，且关闭动作是空操作。"""
    tasks_before = set(asyncio.all_tasks())
    events = [agent_content("A"), agent_content("B"), tool_call_event()]
    source = source_of(*events)

    assert wrap_live_content_events(source, None) is source
    await aclose_live_content_stream(source, None)
    # 空操作：源流逐条保留对象身份，不合并，也不创建后台泵任务。
    outputs = await collect(source)
    assert len(outputs) == len(events)
    assert all(actual is expected for actual, expected in zip(outputs, events))
    assert set(asyncio.all_tasks()) == tasks_before
