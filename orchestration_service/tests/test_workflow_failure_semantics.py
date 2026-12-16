# coding=utf-8
"""项目 MRO 下 agno 3.1.2 工作流失败/错误语义的回归测试。

本项目曾以复制的执行循环（已删除的 ``AsyncHandleEventMixin``）遮蔽框架实现，下列语义
是当时逐项对齐的差距项。删除副本后直接运行框架实现，这些用例守护的是"项目覆写层
（``EventStorageFilterMixin`` 的事件合并/过滤与 run 写入口）不破坏框架语义"
（编号沿用迁移审计的 G 编号）：

- G4：``UnresolvableCallableError`` 必须绕过 ``on_error`` 策略直接外抛；
- G5：``StepOutput(success=False)`` 按 step 的 ``on_error`` 策略升级为工作流级失败；
- G6：外抛前把失败 step 记进 ``step_results``；
- G2/G3：error 终态必须落库 + 发 ``StepError``/``WorkflowError`` 事件 + 外抛；
- G7：暂停时 run 上必须已带输入媒体；
- G13：``WorkflowCompletedEvent.metrics`` 回填。

测试宿主类把 **真实** 的 ``EventStorageFilterMixin`` 与真实 ``agno.workflow.Workflow``
按 ``OrchestrationWorkflow`` 相同的 MRO 次序组合，因此驱动的是框架的 ``_aexecute_stream``
本体（含 tracing 包装链），不是替身。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, AsyncIterator, Optional

import pytest
from agno.db.sqlite import SqliteDb
from agno.media import Image
from agno.run import RunContext
from agno.run.base import RunStatus
from agno.run.workflow import (
    StepErrorEvent,
    WorkflowCompletedEvent,
    WorkflowErrorEvent,
    WorkflowRunOutput,
)
from agno.workflow.step import Step, UnresolvableCallableError
from agno.workflow.types import HumanReview, OnError, StepOutput, WorkflowExecutionInput
from agno.workflow.workflow import Workflow

from workflow.event_storage_filter import EventStorageFilterMixin


class ProjectWorkflow(EventStorageFilterMixin, Workflow):
    """测试宿主类：与 ``OrchestrationWorkflow`` 相同的 mixin 次序。"""


def scripted_step(
    name: str,
    *,
    outputs: Optional[list[StepOutput]] = None,
    raises: Optional[Exception] = None,
    on_error: Optional[OnError] = None,
    **kwargs: Any,
) -> Step:
    """构造"按脚本产出 StepOutput（或抛异常）"的真实 ``Step``。

    刻意不派生子类：agno 的 ``Workflow._get_workflow_data`` 用
    ``STEP_TYPE_MAPPING[type(step)]`` 精确匹配类型，子类会 KeyError；执行循环与
    ``_check_failed_step`` 也都用 ``isinstance(step, Step)`` 判定，必须是真实 ``Step``。
    故这里保留真实 ``Step``、只在其上覆盖 ``aexecute_stream``（实例属性遮蔽类方法）。
    """
    step = Step(
        name=name,
        step_id=f"step-{name}",
        executor=lambda **_: StepOutput(content="noop"),
        **kwargs,
    )
    if on_error is not None:
        step.human_review = HumanReview(on_error=on_error)

    async def _stream(*args: Any, **kw: Any) -> AsyncIterator[StepOutput]:
        if raises is not None:
            raise raises
        for output in outputs or []:
            yield output

    step.aexecute_stream = _stream  # type: ignore[method-assign]
    return step


def make_workflow(*steps: Step, db: Any = None) -> ProjectWorkflow:
    """构造打开了事件落库的测试工作流（``store_events`` 默认 False，需显式打开）。"""
    workflow = ProjectWorkflow(name="test-wf", id="wf-test", db=db, store_events=True, events_to_skip=[])
    workflow.steps = list(steps)
    return workflow


async def drive(
    workflow: ProjectWorkflow,
    run_response: WorkflowRunOutput,
    *,
    execution_input: Optional[WorkflowExecutionInput] = None,
    user_id: str = "u-1",
) -> tuple[list[Any], Optional[Exception]]:
    """驱动真实 ``_aexecute_stream``，返回 ``(事件列表, 外抛异常)``。

    ``user_id`` / ``execution_input`` 必须显式传入：``_aexecute_stream`` 可能被
    openinference 包装器按签名绑定实参，缺参会直接 TypeError。
    """
    events: list[Any] = []
    error: Optional[Exception] = None
    try:
        async for event in workflow._aexecute_stream(
            session_id=run_response.session_id or "s-1",
            user_id=user_id,
            execution_input=execution_input or WorkflowExecutionInput(),
            workflow_run_response=run_response,
            run_context=RunContext(run_id=run_response.run_id, session_id=run_response.session_id),
            stream_events=True,
        ):
            events.append(event)
    except Exception as exc:  # noqa: BLE001 - 测试需要观察外抛异常本身
        error = exc
    return events, error


def new_run(run_id: str, session_id: str) -> WorkflowRunOutput:
    """构造与测试工作流对应的 run 输出对象。"""
    return WorkflowRunOutput(
        run_id=run_id,
        session_id=session_id,
        workflow_name="test-wf",
        workflow_id="wf-test",
    )


def event_names(events: list[Any]) -> list[str]:
    """事件类名列表（断言事件序列用）。"""
    return [type(event).__name__ for event in events]


@pytest.mark.asyncio
async def test_failed_step_output_raises_and_records_failed_step() -> None:
    """G5/G6：on_error=fail 的 step 报 ``success=False`` 时必须中断并记录失败 step。"""
    executed: list[str] = []
    failing = scripted_step(
        "one",
        outputs=[StepOutput(step_name="one", step_id="step-one", content="x", success=False, error="boom")],
        on_error=OnError.fail,
    )
    following = scripted_step(
        "two", outputs=[StepOutput(step_name="two", step_id="step-two", content="ok", success=True)]
    )
    inner = following.aexecute_stream

    async def _tracked(*args: Any, **kw: Any) -> AsyncIterator[StepOutput]:
        executed.append("two")
        async for item in inner(*args, **kw):  # type: ignore[misc]
            yield item

    following.aexecute_stream = _tracked  # type: ignore[method-assign]

    run_response = new_run("run-fail", "s-fail")
    events, error = await drive(make_workflow(failing, following), run_response)

    assert isinstance(error, RuntimeError)
    assert str(error) == "boom"
    # 失败 step 之后不再执行后续 step。
    assert executed == []
    assert run_response.status == RunStatus.error
    # G6：失败 step 以结构化 StepOutput 记进 step_results。
    assert [(item.step_name, item.success) for item in (run_response.step_results or [])] == [("one", False)]
    # G2/G3：error 终态带 WorkflowError 事件，并因失败 step 归属补发 StepError。
    assert any(isinstance(event, WorkflowErrorEvent) for event in events)
    assert any(isinstance(event, StepErrorEvent) for event in events)


@pytest.mark.asyncio
async def test_failed_step_output_is_tolerated_when_on_error_skip() -> None:
    """G5 反向：on_error=skip 时 ``success=False`` 只被跳过，工作流照常完成。"""
    skipped = scripted_step(
        "one",
        outputs=[StepOutput(step_name="one", step_id="step-one", content="x", success=False, error="boom")],
        on_error=OnError.skip,
    )
    following = scripted_step(
        "two", outputs=[StepOutput(step_name="two", step_id="step-two", content="ok", success=True)]
    )
    run_response = new_run("run-skip", "s-skip")

    events, error = await drive(make_workflow(skipped, following), run_response)

    assert error is None
    assert run_response.status == RunStatus.completed
    assert "WorkflowCompletedEvent" in event_names(events)


@pytest.mark.asyncio
async def test_unresolvable_callable_error_bypasses_on_error_skip() -> None:
    """G4：未解析的可调用引用即使配了 on_error=skip 也必须外抛。"""
    broken = scripted_step(
        "one",
        raises=UnresolvableCallableError("unresolved ref"),
        on_error=OnError.skip,
    )
    following = scripted_step(
        "two", outputs=[StepOutput(step_name="two", step_id="step-two", content="ok", success=True)]
    )
    run_response = new_run("run-unresolved", "s-unresolved")

    events, error = await drive(make_workflow(broken, following), run_response)

    assert isinstance(error, UnresolvableCallableError)
    assert run_response.status == RunStatus.error
    assert "WorkflowErrorEvent" in event_names(events)


class _BufferRecorder:
    """最小事件缓冲替身：记录 ``set_run_completed``（终态标记）与 ``add_event`` 调用。"""

    def __init__(self) -> None:
        self.completed: list[tuple[Any, Any]] = []
        self.added: list[tuple[Any, Any]] = []

    def add_event(self, run_id: str, event: Any) -> None:
        self.added.append((run_id, event))

    def set_run_completed(self, run_id: str, status: Any, **kwargs: Any) -> None:
        self.completed.append((run_id, status))


@pytest.mark.asyncio
async def test_step_exception_persists_errored_run_with_error_events(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """G2/G3：step 异常必须把 error 终态（含失败 step 与 error 事件）落进 runs 表。"""
    # SqliteDb 的同步连接在测试结束前不关闭，故用 pytest 的 tmp_path（其清理忽略
    # Windows 上的文件占用错误），不用 TemporaryDirectory。
    db = SqliteDb(db_file=str(tmp_path / "errored-run.db"))
    recorder = _BufferRecorder()
    monkeypatch.setattr("agno.os.managers.event_buffer", recorder)
    failing = scripted_step("one", raises=RuntimeError("kaboom"), on_error=OnError.fail)
    following = scripted_step(
        "two", outputs=[StepOutput(step_name="two", step_id="step-two", content="ok", success=True)]
    )
    run_response = new_run("run-err", "s-err")

    events, error = await drive(make_workflow(failing, following, db=db), run_response)

    assert isinstance(error, RuntimeError)
    assert run_response.status == RunStatus.error
    assert any(isinstance(event, WorkflowErrorEvent) for event in events)
    # 终态标记恰好一次（agno 的 ``_apersist_errored_run_stream`` 内部完成，本分支不再
    # 自行调用 ``set_run_completed``，避免重复标记）。
    assert recorder.completed == [("run-err", RunStatus.error)]

    # 落库断言：runs 表里是 error 终态（而非停留在 running）。
    persisted = db.get_run("run-err")
    assert persisted is not None
    assert persisted.status == RunStatus.error
    # 失败 step 的结构化线索随 run 行落库（post-run / 前端可读）。
    assert [(item.step_name, item.success) for item in (persisted.step_results or [])] == [("one", False)]
    # 错误事件本身也落库（重连回放能看到失败原因）。
    persisted_events = [type(event).__name__ for event in (persisted.events or [])]
    assert "WorkflowErrorEvent" in persisted_events
    assert "StepErrorEvent" in persisted_events


@pytest.mark.asyncio
async def test_input_media_is_recorded_before_pause() -> None:
    """G7：命中 HITL 暂停时，run 上必须已经带好调用方输入媒体。"""
    pausing = scripted_step(
        "one",
        outputs=[StepOutput(step_name="one", step_id="step-one", content="x", success=True)],
        human_review=HumanReview(requires_confirmation=True, confirmation_message="继续？"),
    )
    run_response = new_run("run-pause", "s-pause")
    image = Image(url="http://example.invalid/a.png")

    events, error = await drive(
        make_workflow(pausing),
        run_response,
        execution_input=WorkflowExecutionInput(images=[image]),
    )

    assert error is None
    assert run_response.status == RunStatus.paused
    assert "StepPausedEvent" in event_names(events)
    assert [item.url for item in (run_response.images or [])] == ["http://example.invalid/a.png"]


@pytest.mark.asyncio
async def test_completed_event_metrics_backfilled() -> None:
    """G13：异步事件处理同样把 run 的 metrics 回填进 WorkflowCompletedEvent。"""
    only = scripted_step(
        "one", outputs=[StepOutput(step_name="one", step_id="step-one", content="ok", success=True)]
    )
    run_response = new_run("run-metrics", "s-metrics")

    events, error = await drive(make_workflow(only), run_response)

    assert error is None
    completed = [event for event in events if isinstance(event, WorkflowCompletedEvent)]
    assert completed, event_names(events)
    assert completed[-1].metrics is not None
    assert completed[-1].metrics is run_response.metrics
