# coding=utf-8
"""``/runs`` 事件出口接入实时内容合并（agno 3.x）。

驱动真实的 ``OrchestrationWorkflow._aexecute_stream`` 与真实的
``_apublish_stream_event``：合并后的事件仍然"一次写入 = 一帧 = 一个索引"，
开关关闭时与引入本能力之前逐条一致。

注：loop 事件适配器会在首个 ``loop_execute`` 步骤事件前合成一条
``PlanExecutorStarted``（``CustomEvent``），与合并能力无关；断言因此只针对内容帧
与"帧数 = 写入数"的对应关系。
"""

from __future__ import annotations

import asyncio
import os
import sys

import pytest

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from live_coalescing_testkit import (  # noqa: E402
    Harness,
    agent_content,
    intermediate_content,
    make_coalescer,
    team_content,
    tool_call_event,
)


def _pump_tasks() -> list[asyncio.Task]:
    """当前事件循环里残留的合并抽水泵任务。"""
    return [task for task in asyncio.all_tasks() if task.get_name() == "live-content-coalesce-pump"]


def _event_names(result) -> list[str]:
    """除适配器合成事件外的事件名序列。"""
    return [name for name in result.frame_names if name != "CustomEvent"]


@pytest.mark.asyncio
async def test_enabled_merges_consecutive_content_into_one_frame(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """开启合并：连续增量压成一条，写入条数 = 帧数，索引从 0 递增。"""
    harness = Harness(monkeypatch, coalescer=make_coalescer())

    result = await harness.adrive_runs(
        [agent_content("你"), agent_content("好"), agent_content("！")]
    )

    assert result.content_frames == ["你好！"]
    assert harness.buffer_contents() == ["你好！"]
    assert len(harness.buffer_events()) == len(result.frames)
    assert harness.buffer_indices() == list(range(len(result.frames)))
    assert _pump_tasks() == []


@pytest.mark.asyncio
async def test_disabled_keeps_per_token_frames(monkeypatch: pytest.MonkeyPatch) -> None:
    """关闭合并：逐条写入、逐条成帧，索引连续。"""
    harness = Harness(monkeypatch, coalescer=None)

    result = await harness.adrive_runs(
        [agent_content("你"), agent_content("好"), agent_content("！")]
    )

    assert result.content_frames == ["你", "好", "！"]
    assert harness.buffer_contents() == ["你", "好", "！"]
    assert len(harness.buffer_events()) == len(result.frames)
    assert harness.buffer_indices() == list(range(len(result.frames)))
    assert _pump_tasks() == []


@pytest.mark.asyncio
async def test_non_content_event_flushes_pending_segment(monkeypatch: pytest.MonkeyPatch) -> None:
    """非内容事件是屏障：先冲刷待写段，再原样透传，顺序不变。"""
    harness = Harness(monkeypatch, coalescer=make_coalescer())

    result = await harness.adrive_runs(
        [
            agent_content("a"),
            agent_content("b"),
            tool_call_event(),
            agent_content("c"),
            agent_content("d"),
        ]
    )

    assert result.content_frames == ["ab", "cd"]
    assert _event_names(result) == ["RunContent", "ToolCallStarted", "RunContent"]
    assert harness.buffer_contents() == ["ab", "cd"]
    assert len(harness.buffer_events()) == len(result.frames)


@pytest.mark.asyncio
async def test_max_events_bounds_a_single_frame(monkeypatch: pytest.MonkeyPatch) -> None:
    """达到条数上限立即冲刷：单帧不会超过配置的原始事件数。"""
    harness = Harness(monkeypatch, coalescer=make_coalescer(max_events=2))

    result = await harness.adrive_runs(
        [agent_content("a"), agent_content("b"), agent_content("c"), agent_content("d")]
    )

    assert result.content_frames == ["ab", "cd"]


@pytest.mark.asyncio
async def test_stream_end_flushes_pending_segment(monkeypatch: pytest.MonkeyPatch) -> None:
    """流结束冲刷：即使只有一条增量也必须在执行体结束前送达，不得滞留。"""
    harness = Harness(monkeypatch, coalescer=make_coalescer())

    result = await harness.adrive_runs([agent_content("单条")])

    assert result.content_frames == ["单条"]
    assert harness.buffer_contents() == ["单条"]


@pytest.mark.asyncio
async def test_three_event_types_are_not_merged(monkeypatch: pytest.MonkeyPatch) -> None:
    """RunContent / TeamRunContent / RunIntermediateContent 互不合并。"""
    harness = Harness(monkeypatch, coalescer=make_coalescer())

    result = await harness.adrive_runs(
        [agent_content("a"), team_content("b"), intermediate_content("c")]
    )

    assert _event_names(result) == ["RunContent", "TeamRunContent", "RunIntermediateContent"]
    content_like = [
        content
        for name, content in result.frames
        if name in {"RunContent", "TeamRunContent", "RunIntermediateContent"}
    ]
    assert content_like == ["a", "b", "c"]


@pytest.mark.asyncio
async def test_reasoning_only_deltas_are_merged(monkeypatch: pytest.MonkeyPatch) -> None:
    """只有 reasoning_content 的增量同样合并，且合并后文本完整。"""
    harness = Harness(monkeypatch, coalescer=make_coalescer())

    result = await harness.adrive_runs([agent_content(None, "思"), agent_content(None, "考")])

    assert [(name, content) for name, content in result.frames if name == "RunContent"] == [
        ("RunContent", None)
    ]
    (_, merged_event), = harness.buffer_events()[-1:]
    assert merged_event.reasoning_content == "思考"


@pytest.mark.asyncio
async def test_writes_and_frames_stay_one_to_one(monkeypatch: pytest.MonkeyPatch) -> None:
    """写入条数 = 帧数 = 索引严格递增（含非内容事件）。"""
    harness = Harness(monkeypatch, coalescer=make_coalescer(max_events=3))

    result = await harness.adrive_runs(
        [
            agent_content("a"),
            agent_content("b"),
            agent_content("c"),
            tool_call_event(),
            agent_content("d"),
            agent_content("e"),
        ]
    )

    assert len(harness.buffer_events()) == len(result.frames)
    indices = harness.buffer_indices()
    assert indices == sorted(indices)
    assert len(set(indices)) == len(indices)


@pytest.mark.asyncio
async def test_close_before_stream_end_recovers_pending_tail(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """消费方提前关闭：待写段的尾部仍被补写进事件流，重连回放不丢文本。"""
    harness = Harness(monkeypatch, coalescer=make_coalescer(max_events=2))

    result = await harness.adrive_runs(
        [
            agent_content("a"),
            agent_content("b"),
            agent_content("c"),
            agent_content("d"),
        ],
        close_after=1,
    )

    assert result.content_frames == ["ab"]
    # 关闭时未送达的 c/d 由恢复通道补写（合并形状可能是一条 "cd"，也可能是两条），
    # 关键是不丢文本、且排在已发布内容之后。
    assert harness.buffer_contents()[0] == "ab"
    assert "".join(harness.buffer_contents()[1:]) == "cd"
    assert _pump_tasks() == []
