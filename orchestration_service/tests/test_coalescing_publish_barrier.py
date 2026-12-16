# coding=utf-8
"""合并抽水泵不能跨过尚未发布的终态／暂停屏障。"""

import asyncio

import pytest
from agno.run.workflow import (
    StepExecutorPausedEvent,
    WorkflowCancelledEvent,
    WorkflowCompletedEvent,
    WorkflowErrorEvent,
)

from live_coalescing_testkit import Harness, agent_content, make_coalescer
import workflow.orchestration_workflow as ow
from workflow.content_event_coalescer import acoalesce_content_events


@pytest.mark.asyncio
@pytest.mark.parametrize("enabled", [False, True])
@pytest.mark.parametrize("continued", [False, True])
@pytest.mark.parametrize("terminal_type", [
    WorkflowCompletedEvent, WorkflowErrorEvent, WorkflowCancelledEvent,
    StepExecutorPausedEvent,
])
async def test_sentinel_waits_for_actual_publish(
    monkeypatch, enabled, continued, terminal_type,
):
    """发布内部主动挂起，让后台预读有机会暴露哨兵提前问题。"""
    harness = Harness(monkeypatch, coalescer=make_coalescer() if enabled else None)
    timeline = []
    completed_retentions = []

    async def complete(run_id, status, **kwargs):
        timeline.append(("sentinel", status.value))
        completed_retentions.append(kwargs.get("retention"))

    async def publish(event, *args, **kwargs):
        await asyncio.sleep(0.001)
        timeline.append(("publish", event.event))

    async def retention(run_id):
        return 123456

    monkeypatch.setattr(ow, "acomplete_run", complete)
    monkeypatch.setattr(harness.workflow, "_apublish_stream_event", publish)
    monkeypatch.setattr(harness.workflow, "_build_main_agent_hitl_review", lambda *a: None)
    monkeypatch.setattr(harness.workflow, "_paused_stream_retention", retention)
    terminal = terminal_type(run_id=harness.run_id)
    drive = harness.adrive_continue if continued else harness.adrive_runs
    await drive([agent_content("hello"), terminal])

    sentinel_index = next(i for i, item in enumerate(timeline) if item[0] == "sentinel")
    assert timeline.index(("publish", terminal.event)) < sentinel_index
    assert timeline.index(("publish", "RunContent")) < sentinel_index
    if terminal_type is StepExecutorPausedEvent:
        assert completed_retentions == [123456]
    assert not any(
        t.get_name() == "live-content-coalesce-pump" for t in asyncio.all_tasks()
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("disabled", [False, True])
async def test_close_at_barrier_does_not_ack_source(disabled):
    """提前关闭不能执行屏障后的副作用，降级透传也必须保持此约束。"""
    effects = []

    async def source():
        try:
            yield WorkflowCompletedEvent(run_id="r")
            effects.append("after_yield")
        finally:
            effects.append("closed")

    coalescer = make_coalescer()
    if disabled:
        coalescer.disable("test")
    stream = acoalesce_content_events(source(), coalescer)
    await anext(stream)
    await asyncio.sleep(0)
    assert effects == []
    await stream.aclose()
    assert effects == ["closed"]


@pytest.mark.asyncio
@pytest.mark.parametrize("continued", [False, True])
async def test_real_tail_receives_completion_before_sentinel(monkeypatch, continued):
    """使用真实 Redis tail 实现，底层仅替换为异步内存缓冲，不连接服务。"""
    from agno.run.base import RunStatus
    from redis_event_stream import RedisBufferEventStream
    from test_redis_buffer_event_stream import _FakeRedisBuffer

    harness = Harness(monkeypatch, coalescer=make_coalescer())
    buffer = _FakeRedisBuffer()
    buffer.status = RunStatus.running
    event_stream = RedisBufferEventStream(buffer)
    received = []

    async def tail():
        async for _, frame in event_stream.tail(harness.run_id):
            received.append(frame)

    async def publish(event, *args, **kwargs):
        await asyncio.sleep(0.02)
        await event_stream.add_event(harness.run_id, event)
        buffer.push_live(event, index=buffer.events[-1][0])

    monkeypatch.setattr(harness.workflow, "_apublish_stream_event", publish)
    monkeypatch.setattr(ow, "acomplete_run", event_stream.complete_run)
    reader = asyncio.create_task(tail())
    await asyncio.sleep(0)
    try:
        drive = harness.adrive_continue if continued else harness.adrive_runs
        await drive([
            agent_content("hello"),
            WorkflowCompletedEvent(run_id=harness.run_id),
        ])
        await asyncio.wait_for(reader, timeout=2)
    finally:
        if not reader.done():
            reader.cancel()
            await asyncio.gather(reader, return_exceptions=True)
    assert any("WorkflowCompleted" in frame for frame in received)


@pytest.mark.asyncio
async def test_cancel_while_publishing_does_not_ack_source():
    """消费任务取消后，源流在原任务清理而不继续写结束副作用。"""
    effects = []
    arrived = asyncio.Event()

    async def source():
        try:
            yield WorkflowCompletedEvent(run_id="r")
            effects.append("after_yield")
        finally:
            effects.append("closed")

    async def consume():
        stream = acoalesce_content_events(source(), make_coalescer())
        try:
            async for event in stream:
                arrived.set()
                await asyncio.Event().wait()
        finally:
            await stream.aclose()

    task = asyncio.create_task(consume())
    await arrived.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert effects == ["closed"]
