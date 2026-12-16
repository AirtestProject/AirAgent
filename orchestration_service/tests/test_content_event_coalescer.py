# coding=utf-8
"""``ContentEventCoalescer`` 纯逻辑单测（不触碰事件循环）。

覆盖：分段键、三种事件类型互不合并、交叉流不合并、混合字段拼接、空字段保持、
无 ``reasoning_content`` 字段的事件类型、条数冲刷、可注入时钟的超时冲刷、
``window_id`` 过期信号守卫、媒体字段与结构化内容透传、降级后逐条透传。
"""

from __future__ import annotations

import os
import sys

import pytest
from agno.run.agent import IntermediateRunContentEvent, RunContentEvent
from agno.run.team import RunContentEvent as TeamRunContentEvent

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from workflow import content_event_coalescer as module  # noqa: E402
from workflow.content_event_coalescer import ContentEventCoalescer  # noqa: E402


class FakeClock:
    """可手动推进的单调时钟。"""

    def __init__(self, start: float = 100.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def agent_content(content=None, reasoning=None, *, created_at=1, **overrides):
    """构造 Agent 流内容增量事件。"""
    payload = {
        "run_id": "run-1",
        "agent_id": "agent-1",
        "step_id": "step-1",
        "content": content,
        "reasoning_content": reasoning,
        "created_at": created_at,
    }
    payload.update(overrides)
    return RunContentEvent(**payload)


def team_content(content=None, reasoning=None, *, created_at=1, **overrides):
    """构造 Team 流内容增量事件。"""
    payload = {
        "run_id": "run-team",
        "team_id": "team-1",
        "step_id": "step-1",
        "content": content,
        "reasoning_content": reasoning,
        "created_at": created_at,
    }
    payload.update(overrides)
    return TeamRunContentEvent(**payload)


def intermediate_content(content=None, *, created_at=1, **overrides):
    """构造工作流中间内容事件（该类型没有 reasoning_content 字段）。"""
    payload = {
        "run_id": "run-1",
        "agent_id": "agent-1",
        "step_id": "step-1",
        "content": content,
        "created_at": created_at,
    }
    payload.update(overrides)
    return IntermediateRunContentEvent(**payload)


def make_coalescer(**kwargs) -> ContentEventCoalescer:
    """构造默认参数的合并器（时钟可由测试注入）。"""
    kwargs.setdefault("max_events", 5)
    kwargs.setdefault("window_ms", 30)
    return ContentEventCoalescer(**kwargs)


# ----------------------------------------------------------------------
# 合并范围
# ----------------------------------------------------------------------
def test_three_event_types_never_merge():
    """RunContent / TeamRunContent / RunIntermediateContent 互不合并。"""
    coalescer = make_coalescer()
    events = [
        agent_content("a"),
        team_content("b"),
        intermediate_content("c"),
    ]

    outputs = []
    for event in events:
        if not coalescer.offer(event, now=0.0):
            outputs.extend(coalescer.flush_all())
            assert coalescer.offer(event, now=0.0)
    outputs.extend(coalescer.flush_all())

    assert [out.event for out in outputs] == [
        "RunContent",
        "TeamRunContent",
        "RunIntermediateContent",
    ]
    assert [out.content for out in outputs] == ["a", "b", "c"]


def test_cross_stream_events_do_not_merge():
    """不同 agent_id 的交叉流各自成段，顺序不变。"""
    coalescer = make_coalescer()
    first = agent_content("A1")
    second = agent_content("B1", agent_id="agent-2")
    third = agent_content("A2")

    outputs = []
    for event in (first, second, third):
        if not coalescer.offer(event, now=0.0):
            outputs.extend(coalescer.flush_all())
            assert coalescer.offer(event, now=0.0)
    outputs.extend(coalescer.flush_all())

    assert [out.content for out in outputs] == ["A1", "B1", "A2"]
    assert [out.agent_id for out in outputs] == ["agent-1", "agent-2", "agent-1"]


def test_step_id_change_splits_segment():
    """step_id 变化立即切段。"""
    coalescer = make_coalescer()
    assert coalescer.offer(agent_content("A"), now=0.0)
    assert not coalescer.offer(agent_content("B", step_id="step-2"), now=0.0)

    merged = coalescer.flush_all()
    assert [out.content for out in merged] == ["A"]
    assert coalescer.offer(agent_content("B", step_id="step-2"), now=0.0)
    assert [out.content for out in coalescer.flush_all()] == ["B"]


def test_structured_content_passthrough():
    """content_type 非 str 或 content 是对象时不参与合并。"""
    structured = agent_content({"text": "x"}, content_type="json")
    object_content = agent_content(["a", "b"])

    assert not ContentEventCoalescer.is_coalescable(structured)
    assert not ContentEventCoalescer.is_coalescable(object_content)


def test_media_or_reference_fields_passthrough():
    """带 citations / image / response_audio / references 的事件原样透传。"""
    for field_name, value in (
        ("citations", ["cite-1"]),
        ("response_audio", {"id": "audio-1"}),
        ("references", ["ref-1"]),
    ):
        event = agent_content("x", **{field_name: value})
        assert not ContentEventCoalescer.is_coalescable(event), field_name


def test_non_content_event_passthrough():
    """非内容事件（如工具调用）不参与合并。"""
    from agno.run.agent import ToolCallStartedEvent

    event = ToolCallStartedEvent(run_id="run-1", agent_id="agent-1", tool=None)
    assert not ContentEventCoalescer.is_coalescable(event)


# ----------------------------------------------------------------------
# 拼接语义
# ----------------------------------------------------------------------
def test_content_and_reasoning_concatenated_in_order():
    """两个字段各自按到达顺序拼接。"""
    coalescer = make_coalescer()
    assert coalescer.offer(agent_content("你", created_at=1), now=0.0)
    assert coalescer.offer(agent_content("好", created_at=2), now=0.0)
    assert coalescer.offer(agent_content("！", created_at=3), now=0.0)

    merged = coalescer.flush_all()
    assert len(merged) == 1
    assert merged[0].content == "你好！"
    assert merged[0].reasoning_content is None
    assert merged[0].created_at == 3


def test_reasoning_only_segment_keeps_content_none():
    """整段只有推理内容时，content 保持原值（None），reasoning 拼接。"""
    coalescer = make_coalescer()
    assert coalescer.offer(agent_content(reasoning="想"), now=0.0)
    assert coalescer.offer(agent_content(reasoning="一想"), now=0.0)

    merged = coalescer.flush_all()
    assert merged[0].reasoning_content == "想一想"
    assert merged[0].content is None


def test_mixed_field_shapes_merge_with_flattened_order():
    """同一段内允许混合形状；两个字段分别拼接，跨字段顺序被压平。"""
    coalescer = make_coalescer()
    assert coalescer.offer(agent_content("A"), now=0.0)
    assert coalescer.offer(agent_content(reasoning="B"), now=0.0)
    assert coalescer.offer(agent_content("C", reasoning="D"), now=0.0)

    merged = coalescer.flush_all()
    assert len(merged) == 1
    assert merged[0].content == "AC"
    assert merged[0].reasoning_content == "BD"


def test_empty_content_does_not_introduce_empty_string():
    """整段 content 都为空时保持空值，不引入空字符串。"""
    coalescer = make_coalescer()
    assert coalescer.offer(agent_content(reasoning="r1"), now=0.0)
    assert coalescer.offer(agent_content(reasoning="r2"), now=0.0)

    merged = coalescer.flush_all()
    assert merged[0].content is None
    assert merged[0].content != ""


def test_intermediate_content_has_no_reasoning_field():
    """RunIntermediateContent 没有 reasoning_content 字段，合并不得抛异常。"""
    coalescer = make_coalescer()
    assert coalescer.offer(intermediate_content("中"), now=0.0)
    assert coalescer.offer(intermediate_content("间"), now=0.0)

    merged = coalescer.flush_all()
    assert len(merged) == 1
    assert merged[0].content == "中间"
    assert not hasattr(merged[0], "reasoning_content")


def test_last_provider_data_and_references_wins():
    """model_provider_data / references 取段内最后一个非空值。"""
    coalescer = make_coalescer()
    assert coalescer.offer(agent_content("a", model_provider_data={"n": 1}), now=0.0)
    assert coalescer.offer(agent_content("b", model_provider_data={"n": 2}), now=0.0)
    assert coalescer.offer(agent_content("c"), now=0.0)

    merged = coalescer.flush_all()
    assert merged[0].model_provider_data == {"n": 2}


def test_single_event_segment_returns_same_object():
    """只含一条事件的段不复制对象，保证行为与关闭合并时一致。"""
    coalescer = make_coalescer()
    event = agent_content("solo")
    assert coalescer.offer(event, now=0.0)

    assert coalescer.flush_all() == [event]
    assert coalescer.flush_all() == []


# ----------------------------------------------------------------------
# 窗口与冲刷
# ----------------------------------------------------------------------
def test_max_events_marks_segment_full():
    """达到条数上限后段标记为满，调用方据此立即冲刷。"""
    coalescer = make_coalescer(max_events=3)
    for index in range(3):
        assert coalescer.offer(agent_content(str(index)), now=0.0)
    assert coalescer.is_full
    assert not coalescer.offer(agent_content("3"), now=0.0)

    merged = coalescer.flush_all()
    assert merged[0].content == "012"
    assert not coalescer.is_full


def test_window_timeout_with_injected_clock():
    """注入时钟推进到窗口上限后才允许超时冲刷。"""
    clock = FakeClock()
    coalescer = make_coalescer(window_ms=30, clock=clock)
    assert coalescer.offer(agent_content("A"), now=clock.now)
    window_id = coalescer.window_id
    assert window_id is not None

    clock.advance(0.029)
    assert coalescer.flush_due(window_id) == []
    assert coalescer.window_id == window_id

    clock.advance(0.002)
    merged = coalescer.flush_due(window_id)
    assert [out.content for out in merged] == ["A"]
    assert coalescer.window_id is None
    assert coalescer.stats.window_timeouts == 1
    assert coalescer.stats.flush_reasons["timeout"] == 1


def test_stale_window_id_is_ignored():
    """过期窗口标识不冲刷新的待写段。"""
    clock = FakeClock()
    coalescer = make_coalescer(window_ms=10, clock=clock)
    assert coalescer.offer(agent_content("A"), now=clock.now)
    old_window = coalescer.window_id
    assert [out.content for out in coalescer.flush_all()] == ["A"]

    # 关掉上一段后开新段，其窗口标识必然不同。
    assert coalescer.offer(agent_content("B"), now=clock.now)
    new_window = coalescer.window_id
    assert new_window != old_window

    clock.advance(1.0)
    assert coalescer.flush_due(old_window) == []
    assert coalescer.window_id == new_window
    assert [out.content for out in coalescer.flush_due(new_window)] == ["B"]


def test_window_id_is_monotonic_per_segment():
    """每个新段分配更大的窗口标识。"""
    clock = FakeClock()
    coalescer = make_coalescer(clock=clock)
    seen = []
    for text in ("a", "b", "c"):
        assert coalescer.offer(agent_content(text), now=clock.now)
        seen.append(coalescer.window_id)
        coalescer.flush_all()
    assert seen == sorted(seen)
    assert len(set(seen)) == 3


def test_stats_track_raw_segments_and_ratio():
    """统计记录原始事件数、段数、输出数与合并倍数。"""
    coalescer = make_coalescer(max_events=2)
    assert coalescer.offer(agent_content("a"), now=0.0)
    assert coalescer.offer(agent_content("b"), now=0.0)
    coalescer.flush_all()
    assert coalescer.offer(agent_content("c"), now=0.0)
    coalescer.flush_all()

    stats = coalescer.stats
    assert stats.raw_events == 3
    assert stats.segments == 2
    assert stats.output_events == 2
    assert stats.merge_ratio == 1.5
    assert stats.max_segment_chars == 2
    assert "raw=3" in coalescer.summary_line()


# ----------------------------------------------------------------------
# 降级
# ----------------------------------------------------------------------
def test_merge_failure_degrades_to_passthrough(monkeypatch: pytest.MonkeyPatch):
    """合并抛异常时把段内原始事件按到达顺序输出，并关闭本次执行体的合并。"""
    coalescer = make_coalescer()
    first = agent_content("A")
    second = agent_content("B")
    assert coalescer.offer(first, now=0.0)
    assert coalescer.offer(second, now=0.0)

    def _boom(_segment):
        raise RuntimeError("merge boom")

    monkeypatch.setattr(module, "_build_merged_event", _boom)

    outputs = coalescer.flush_all()
    assert outputs == [first, second]
    assert coalescer.disabled
    assert coalescer.stats.degraded
    assert "merge boom" in coalescer.stats.degraded_reason
    assert coalescer.offer(agent_content("C"), now=0.0) is False


def test_disable_makes_offer_return_false():
    """降级后 offer 恒返回 False（调用方逐条透传）。"""
    coalescer = make_coalescer()
    coalescer.disable("unit test")

    assert coalescer.offer(agent_content("A"), now=0.0) is False
    assert coalescer.flush_all() == []
    assert "degraded=unit test" in coalescer.summary_line()


def test_invalid_parameters_fall_back_to_defaults():
    """非正数参数回退默认值（配置层已校验，这里兜住直接构造的调用方）。"""
    coalescer = ContentEventCoalescer(max_events=0, window_ms=-1)
    assert coalescer.max_events == 5
    assert coalescer.window_seconds == pytest.approx(0.03)
