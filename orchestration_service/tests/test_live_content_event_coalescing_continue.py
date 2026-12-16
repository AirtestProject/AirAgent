# coding=utf-8
"""``/continue`` 事件出口接入实时内容合并（agno 3.x）。

续跑与首跑共用同一个合并出口（``_aiter_coalesced_loop_events``），但每个执行体
各自创建合并器：同一 workflow 实例连续多次续跑不得共享分段状态。
"""

from __future__ import annotations

import os
import sys

import pytest

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from live_coalescing_testkit import (  # noqa: E402
    Harness,
    agent_content,
    make_coalescer,
    tool_call_event,
)


@pytest.mark.asyncio
async def test_continue_merges_content_events(monkeypatch: pytest.MonkeyPatch) -> None:
    """续跑出口同样按窗口合并，且写入条数等于帧数。"""
    harness = Harness(monkeypatch, coalescer=make_coalescer())

    result = await harness.adrive_continue(
        [agent_content("续"), agent_content("跑"), agent_content("！")]
    )

    assert result.content_frames == ["续跑！"]
    assert harness.buffer_contents() == ["续跑！"]
    assert len(harness.buffer_events()) == len(result.frames)


@pytest.mark.asyncio
async def test_continue_passes_through_when_disabled(monkeypatch: pytest.MonkeyPatch) -> None:
    """关闭合并时续跑出口逐条透传。"""
    harness = Harness(monkeypatch, coalescer=None)

    result = await harness.adrive_continue([agent_content("a"), agent_content("b")])

    assert result.content_frames == ["a", "b"]
    assert harness.buffer_contents() == ["a", "b"]


@pytest.mark.asyncio
async def test_continue_flushes_before_barrier(monkeypatch: pytest.MonkeyPatch) -> None:
    """续跑中的工具调用事件同样是屏障，前后文本不得跨段合并。"""
    harness = Harness(monkeypatch, coalescer=make_coalescer())

    result = await harness.adrive_continue(
        [agent_content("a"), agent_content("b"), tool_call_event(), agent_content("c")]
    )

    assert result.content_frames == ["ab", "c"]
    assert harness.buffer_contents() == ["ab", "c"]


@pytest.mark.asyncio
async def test_repeated_continue_runs_are_isolated(monkeypatch: pytest.MonkeyPatch) -> None:
    """同一 workflow 实例连续两次续跑：各自成段，不共享待写段与窗口。"""
    harness = Harness(monkeypatch, coalescer=make_coalescer())

    first = await harness.adrive_continue([agent_content("一"), agent_content("二")])
    second = await harness.adrive_continue([agent_content("三"), agent_content("四")])

    assert first.content_frames == ["一二"]
    assert second.content_frames == ["三四"]
    assert harness.buffer_contents() == ["一二", "三四"]
    indices = harness.buffer_indices()
    assert indices == sorted(indices)
    assert len(set(indices)) == len(indices)


@pytest.mark.asyncio
async def test_continue_stream_end_flushes_pending(monkeypatch: pytest.MonkeyPatch) -> None:
    """续跑流结束必须冲刷待写段，否则最后一小段文本不会送达。"""
    harness = Harness(monkeypatch, coalescer=make_coalescer())

    result = await harness.adrive_continue([agent_content("尾")])

    assert result.content_frames == ["尾"]
    assert harness.buffer_contents() == ["尾"]
