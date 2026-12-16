# coding=utf-8
"""``iter_runnable_events`` 跨进程取消检查（is_workflow_cancelled）节流测试。

热路径上每个事件原本都执行一次 Redis EXISTS（is_workflow_cancelled），高频事件流
下 Redis 命令量翻倍且每事件转发延迟多付一个串行 RTT。修复后按
``_CROSS_CANCEL_CHECK_INTERVAL_SECONDS``（0.5s）做时间节流：首个事件立即检查，
窗口内的事件跳过，窗口过后再次检查；取消被检出时的终态语义不变。

用可控 fake clock（patch ``digital_worker.streaming.monotonic``）驱动，避免真实
睡眠；registry 与 schedule_remote_cancel 均 mock，不触网。
"""

from __future__ import annotations

import os
import sys
from typing import Any, AsyncIterator

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from digital_worker.types import DigitalWorkerTerminalState  # noqa: E402
from schema.agent_info import AgentInfo  # noqa: E402


class _FakeClock:
    """可控单调时钟：测试按事件推进 ``now``，驱动节流窗口判断。"""

    def __init__(self, start: float = 1000.0) -> None:
        self.now = start


def _ev(name: str, run_id: str) -> MagicMock:
    """构造最小可用远程事件（仿 agno SSE 事件）。"""
    ev = MagicMock()
    ev.event = name
    ev.run_id = run_id
    ev.content = ""
    ev.reasoning_content = ""
    ev.is_paused = False
    ev.metrics = None
    ev.additional_input = None
    return ev


def _agent_info() -> AgentInfo:
    return AgentInfo(
        agent_id="dw-test",
        name="dw",
        version="1",
        endpoint="http://x",
        visible_scope=["public"],
    )


async def _drive(
    events: list[Any],
    clock: _FakeClock,
    *,
    cancel_outcomes: list[bool] | None = None,
    advance_before: dict[int, float] | None = None,
    workflow_run_id: str | None = "wf-1",
) -> tuple[list[DigitalWorkerTerminalState], int]:
    """驱动 ``iter_runnable_events``，返回 (终态列表, is_workflow_cancelled 调用次数)。

    每个事件产出前把时钟推进 0.1s（模拟高频事件流）；``advance_before``
    可在指定事件序号前额外推进（模拟节流窗口已过）。``cancel_outcomes``
    按调用次序给出检查返回值（默认恒 False）。
    """
    from agno.agent import RemoteAgent

    from streaming_helpers import drive_stream

    runnable = RemoteAgent(base_url="https://host", agent_id="dw-test")
    registry = MagicMock()
    outcomes = list(cancel_outcomes) if cancel_outcomes is not None else []
    check = AsyncMock(
        side_effect=lambda *_a: outcomes.pop(0) if outcomes else False
    )
    registry.is_workflow_cancelled = check

    async def _stream() -> AsyncIterator[Any]:
        for i, e in enumerate(events):
            clock.now += 0.1
            if advance_before and i in advance_before:
                clock.now += advance_before[i]
            yield e

    terminals: list[DigitalWorkerTerminalState] = []
    with (
        patch("digital_worker.streaming.schedule_remote_cancel"),
        patch("digital_worker.streaming.monotonic", side_effect=lambda: clock.now),
    ):
        async for item in drive_stream(
            step_id="s1",
            agent_info=_agent_info(),
            runnable=runnable,
            stream=_stream(),
            workflow_run_id=workflow_run_id,
            session_state={},
            run_session_id="sess-1",
            user_id="user-1",
            instruction="task instruction",
            is_workflow_cancelled=registry.is_workflow_cancelled,
        ):
            if isinstance(item, DigitalWorkerTerminalState):
                terminals.append(item)
    return terminals, check.call_count


@pytest.mark.asyncio
async def test_burst_events_checked_once_within_window():
    """节流窗口内的连续事件只触发首次检查（每事件一查的旧行为会查 5 次）。"""
    clock = _FakeClock()
    # 5 个事件，时钟每事件仅推进 0.1s（累计 0.4s < 0.5s 窗口）
    terminals, checks = await _drive(
        [_ev("RunContent", "rr-1") for _ in range(5)], clock
    )
    # 无取消：正常走完事件流产出 completed/error 终态，检查仅 1 次
    assert checks == 1
    assert len(terminals) == 1


@pytest.mark.asyncio
async def test_check_resumes_after_window_elapses():
    """节流窗口过后再次检查：第 6 个事件前推进 0.6s，应出现第二次检查。"""
    clock = _FakeClock()
    events = [_ev("RunContent", "rr-1") for _ in range(6)]
    terminals, checks = await _drive(events, clock, advance_before={5: 0.6})
    assert checks == 2
    assert len(terminals) == 1


@pytest.mark.asyncio
async def test_cancel_detection_still_terminal():
    """检查命中取消时语义不变：产出 cancelled 终态并停止消费后续事件。"""
    clock = _FakeClock()
    # 首次检查即返回 True：远端通知 + cancelled 终态
    terminals, checks = await _drive(
        [_ev("RunContent", "rr-1") for _ in range(3)],
        clock,
        cancel_outcomes=[True],
    )
    assert checks == 1
    assert len(terminals) == 1
    assert terminals[0].status == "cancelled"
    assert "cancelled (cross-process)" in (terminals[0].error_message or "")


@pytest.mark.asyncio
async def test_no_workflow_association_skips_query():
    """无工作流关联时，即使注入查询可返回取消，也不访问跨进程存储。"""
    terminals, checks = await _drive(
        [_ev("RunCompleted", "rr-1")], _FakeClock(),
        cancel_outcomes=[True], workflow_run_id=None,
    )
    assert checks == 0
    assert terminals[0].status == "completed"
