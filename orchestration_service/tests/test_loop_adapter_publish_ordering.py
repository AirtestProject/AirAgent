# coding=utf-8
"""loop 事件适配器与事件流发布的分工（agno 3.x "执行循环不做传输"）回归测试。

agno 3.x 由消费方（后台生产者 / 续跑发布方）对每个 yield 出来的事件调
``_apublish_stream_event``。适配器若在 yield 前自己写事件流就是双写；若在 yield 前
写终态哨兵（``acomplete_run``），消费方随后发布的终态 / 暂停事件会排在哨兵之后，
在线 tail 读到哨兵即收尾、收不到这条事件。

覆盖：
1. 适配器合成事件（PlanExecutorStarted）只 yield、不自行写事件流；
2. WorkflowCompleted / WorkflowError / WorkflowCancelled：先发布、后写终态；
3. 主 Agent 暂停（StepExecutorPaused）：先发布、后写 paused 终态（带保留时长）。
"""

from __future__ import annotations

import os

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

from typing import Any, AsyncIterator  # noqa: E402

import pytest  # noqa: E402
from agno.run.base import RunStatus  # noqa: E402
from agno.run.workflow import (  # noqa: E402
    StepExecutorPausedEvent,
    StepStartedEvent,
    WorkflowCancelledEvent,
    WorkflowCompletedEvent,
    WorkflowErrorEvent,
    WorkflowRunOutput,
)

import workflow.orchestration_workflow as ow  # noqa: E402
from workflow.orchestration_workflow import STEP_LOOP_EXECUTE, OrchestrationWorkflow  # noqa: E402

RUN_ID = "run-publish-order"
SESSION_ID = "sess-publish-order"


class _RecordingStream:
    """记录适配器直接写事件流的调用（期望为空）。"""

    def __init__(self) -> None:
        self.added: list[tuple[str, Any]] = []

    async def add_event(self, run_id: str, event: Any) -> int:
        self.added.append((run_id, event))
        return len(self.added) - 1


class _HitlRegistryStub:
    """``max_deadline_for_workflow`` 返回固定 deadline，便于断言保留时长被透传。"""

    def __init__(self, deadline: float | None) -> None:
        self._deadline = deadline

    async def max_deadline_for_workflow(self, run_id: str) -> float | None:
        return self._deadline


@pytest.fixture
def recorder(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """统一桩：时间线（发布 / 终态）、事件流直写记录与 HITL 注册表。"""
    timeline: list[tuple[str, Any]] = []
    stream = _RecordingStream()

    async def _acomplete_run(run_id: str, status: RunStatus, *, retention: int | None = None) -> None:
        timeline.append(("complete", (run_id, status, retention)))

    monkeypatch.setattr(ow, "acomplete_run", _acomplete_run)
    monkeypatch.setattr(ow, "get_run_event_stream", lambda: stream)
    monkeypatch.setattr(ow, "get_hitl_registry", lambda: _HitlRegistryStub(None))
    monkeypatch.setattr(ow, "sync_task_activity", lambda *args, **kwargs: None)
    return {"timeline": timeline, "stream": stream}


async def _consume(events: list[Any], timeline: list[tuple[str, Any]]) -> list[Any]:
    """扮演消费方：每拿到一个事件就记一次"发布"，再拉取下一个。"""
    workflow = OrchestrationWorkflow()
    run_response = WorkflowRunOutput(run_id=RUN_ID, session_id=SESSION_ID, events=[])

    async def _source() -> AsyncIterator[Any]:
        for event in events:
            yield event

    yielded: list[Any] = []
    async for event in workflow._adapt_loop_workflow_events(
        _source(),
        SESSION_ID,
        run_id=RUN_ID,
        workflow_run_response=run_response,
    ):
        timeline.append(("publish", getattr(event, "custom_event", None) or event.event))
        yielded.append(event)
    return yielded


@pytest.mark.asyncio
async def test_synthetic_adapter_events_are_not_written_by_adapter(recorder):
    """合成事件只 yield：写事件流由消费方负责，适配器再写一次就是双写。"""
    yielded = await _consume(
        [StepStartedEvent(run_id=RUN_ID, step_name=STEP_LOOP_EXECUTE)],
        recorder["timeline"],
    )

    assert getattr(yielded[0], "custom_event", None) == "PlanExecutorStarted"
    assert yielded[0].run_id == RUN_ID
    assert recorder["stream"].added == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("event", "status"),
    [
        (WorkflowCompletedEvent(run_id=RUN_ID), RunStatus.completed),
        (WorkflowErrorEvent(run_id=RUN_ID, error="boom"), RunStatus.error),
        (WorkflowCancelledEvent(run_id=RUN_ID), RunStatus.cancelled),
    ],
)
async def test_terminal_status_written_after_terminal_event_published(recorder, event, status):
    """终态哨兵必须晚于终态事件的发布，否则在线 tail 收不到终态事件。"""
    await _consume([event], recorder["timeline"])

    assert recorder["timeline"] == [
        ("publish", event.event),
        ("complete", (RUN_ID, status, None)),
    ]
    assert recorder["stream"].added == []


@pytest.mark.asyncio
async def test_synthetic_started_is_stored_and_original_dropped(recorder):
    """合成 PlanExecutorStarted 必须落库，且落库顺序与发布序号一致。

    真实链路：框架先把 StepStarted 追加进 ``run_response.events``，外层适配器
    随后合成 PlanExecutorStarted 并**先发布**（序号更小）。若只 append，DB 顺序
    会是 StepStarted(23) -> PlanExecutorStarted(22)，回放出现回退；必须把合成
    副本插到当前事件之前。随后框架存入的原始 PlanExecutorStarted 要被移除。
    """
    from schema.workflow_events import PlanExecutorEvent

    workflow = OrchestrationWorkflow()
    workflow.store_events = True
    step_started = StepStartedEvent(run_id=RUN_ID, step_name=STEP_LOOP_EXECUTE)
    original = PlanExecutorEvent(run_id=RUN_ID, custom_event="PlanExecutorStarted")
    # 框架已先存 StepStarted。
    run_response = WorkflowRunOutput(
        run_id=RUN_ID, session_id=SESSION_ID, events=[step_started]
    )

    async def _source() -> AsyncIterator[Any]:
        yield step_started
        # 框架在 yield 原始事件前已把它追加进落库列表。
        run_response.events.append(original)
        yield original

    yielded: list[Any] = []
    async for event in workflow._adapt_loop_workflow_events(
        _source(),
        SESSION_ID,
        run_id=RUN_ID,
        workflow_run_response=run_response,
    ):
        # 模拟消费方发布时回填序号。
        event.event_index = len(yielded)
        yielded.append(event)

    assert yielded[0] is not original
    assert getattr(yielded[0], "custom_event", None) == "PlanExecutorStarted"
    assert yielded[1] is step_started
    # DB 顺序必须与发布顺序一致，且序号严格递增。
    assert run_response.events == [yielded[0], step_started]
    assert [item.event_index for item in run_response.events] == [0, 1]
    # dataclass 默认 __eq__ 会把字段相同的合成/原始副本视为相等，这里按 identity 断言。
    assert all(item is not original for item in run_response.events)


@pytest.mark.asyncio
async def test_plan_step_started_branch_inserts_synthetic_before_current(recorder):
    """PlanStepStarted 分支同样要先发布合成事件，落库也必须插到当前事件之前。"""
    from schema.task_events import PlanStepStartedEvent

    workflow = OrchestrationWorkflow()
    workflow.store_events = True
    plan_step = PlanStepStartedEvent(
        run_id=RUN_ID, plan_id="plan-1", step_id="step-1"
    )
    # 框架已先存当前 PlanStepStarted（非 loop_execute StepStarted，走第二分支）。
    run_response = WorkflowRunOutput(
        run_id=RUN_ID, session_id=SESSION_ID, events=[plan_step]
    )

    async def _source() -> AsyncIterator[Any]:
        yield plan_step

    yielded: list[Any] = []
    async for event in workflow._adapt_loop_workflow_events(
        _source(),
        SESSION_ID,
        run_id=RUN_ID,
        workflow_run_response=run_response,
    ):
        event.event_index = len(yielded)
        yielded.append(event)

    assert getattr(yielded[0], "custom_event", None) == "PlanExecutorStarted"
    # 合成事件落库在已被框架存入的 PlanStepStarted 之前。
    assert run_response.events[0] is yielded[0]
    assert run_response.events[1] is plan_step


@pytest.mark.asyncio
async def test_paused_status_written_after_pause_event_published(recorder, monkeypatch):
    """主 Agent 暂停：先发布暂停事件，再按 HITL deadline 写 paused 终态。"""
    monkeypatch.setattr(ow, "get_hitl_registry", lambda: _HitlRegistryStub(10_000.0))
    monkeypatch.setattr(ow, "time", lambda: 1_000.0)
    pause_event = StepExecutorPausedEvent(
        run_id=RUN_ID,
        session_id=SESSION_ID,
        step_name=STEP_LOOP_EXECUTE,
        executor_requirements=[],
    )

    await _consume([pause_event], recorder["timeline"])

    # loop_execute 的首个事件会先触发合成的 PlanExecutorStarted
    assert recorder["timeline"] == [
        ("publish", "PlanExecutorStarted"),
        ("publish", "StepExecutorPaused"),
        ("complete", (RUN_ID, RunStatus.paused, 10_000 - 1_000 + 3600)),
    ]
    assert recorder["stream"].added == []
