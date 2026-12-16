"""取消尾部的成功兼容事件不能流向 SSE 或落入运行历史。"""

import asyncio
from types import SimpleNamespace

import pytest
from agno.run.base import RunStatus

from utils.workflow_cancellation import iter_with_workflow_cancellation


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [RunStatus.cancelled, "CANCELLED", "cancelled"])
async def test_cancelled_completion_is_removed_without_skipping_source_cleanup(status):
    """即使没有观察到取消事件，运行终态也足以过滤成功尾事件；源流必须消费到结束。"""
    run = SimpleNamespace(status=status, events=[])
    reference = run.events
    finished = []
    completed = SimpleNamespace(event="WorkflowCompleted", run_id="root", run_output=run)

    async def source():
        try:
            run.events.append(completed)
            yield completed
            finished.append("persisted after yield")
        finally:
            finished.append("closed")

    events = [
        event async for event in iter_with_workflow_cancellation(source(), "root", run=run)
    ]
    assert events == []
    assert reference is run.events
    assert run.events == []
    assert finished == ["persisted after yield", "closed"]


@pytest.mark.asyncio
async def test_cancelled_child_does_not_suppress_successful_root():
    """子工作流取消不能让成功的父工作流失去自己的完成事件。"""
    run = SimpleNamespace(status=RunStatus.completed, events=[])
    child_cancel = SimpleNamespace(event="WorkflowCancelled", run_id="child")
    root_complete = SimpleNamespace(event="WorkflowCompleted", run_id="root")

    async def source():
        yield child_cancel
        yield root_complete

    events = [
        event async for event in iter_with_workflow_cancellation(source(), "root", run=run)
    ]
    assert events == [child_cancel, root_complete]


@pytest.mark.asyncio
async def test_root_cancel_keeps_child_completion_but_drops_own_success_tail():
    """取消依据按 run_id 隔离，只删除当前运行的尾事件，不误删其他完成事件。"""
    child_complete = SimpleNamespace(event="WorkflowCompleted", run_id="child")
    cancelled = SimpleNamespace(event="WorkflowCancelled", run_id="root")
    completed = SimpleNamespace(event="WorkflowCompleted", run_id="root")
    run = SimpleNamespace(status=RunStatus.running, events=[child_complete, cancelled])

    async def source():
        yield child_complete
        yield cancelled
        run.events.append(completed)
        yield completed

    events = [
        event async for event in iter_with_workflow_cancellation(source(), "root", run=run)
    ]
    assert events == [child_complete, cancelled]
    assert run.events == [child_complete, cancelled]


@pytest.mark.asyncio
async def test_filtered_tail_stops_watcher_and_preserves_late_source_error():
    """未交付取消事件时也在尾事件处停同步器；继续消费以保留落库异常和关闭语义。"""
    run_id = "cancelled-tail"
    run = SimpleNamespace(status=RunStatus.cancelled, events=[])
    closed = []

    async def source():
        try:
            yield SimpleNamespace(event="WorkflowStarted", run_id=run_id)
            yield SimpleNamespace(event="WorkflowCompleted", run_id=run_id)
            assert not any(
                task.get_name() == f"workflow-cancel:{run_id}"
                for task in asyncio.all_tasks()
            )
            raise ValueError("late persistence failure")
        finally:
            closed.append(True)

    stream = iter_with_workflow_cancellation(source(), run_id, run=run)
    assert (await anext(stream)).event == "WorkflowStarted"
    with pytest.raises(ValueError, match="late persistence failure"):
        await anext(stream)
    assert closed == [True]
