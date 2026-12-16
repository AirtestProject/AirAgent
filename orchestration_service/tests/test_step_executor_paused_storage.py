# coding=utf-8
"""验证主 Agent executor-HITL 暂停事件可以持久化到 Workflow run。"""

from __future__ import annotations

import pytest
from agno.run import RunContext
from agno.run.workflow import StepExecutorPausedEvent, WorkflowRunOutput
from agno.workflow.workflow import Workflow

from workflow.orchestration_workflow import OrchestrationWorkflow


def test_workflow_builds_only_loop_execution_steps() -> None:
    """主工作流不再构造任何 DAG 执行步骤。"""
    workflow = OrchestrationWorkflow()
    step_names = {step.name for step in workflow.steps}

    assert {"prepare_loop_agent_input", "loop_execute"} <= step_names
    assert {
        "orchestrate",
        "validate_plan",
        "flatten_plan",
        "execute_plan",
        "format_result",
    }.isdisjoint(step_names)


def _pause_event() -> StepExecutorPausedEvent:
    """构造用于持久化测试的 executor 暂停事件。"""
    return StepExecutorPausedEvent(
        run_id="workflow_run_storage",
        workflow_id="workflow_1",
        workflow_name="workflow",
        session_id="session_storage",
        step_name="loop_execute",
        step_index=4,
        step_id="step_loop",
        executor_id="digital_worker_proxy_agent",
        executor_name="Digital Worker",
        executor_run_id="agent_run_storage",
        executor_type="agent",
        executor_requirements=[],
    )


def test_append_pause_event_is_idempotent_and_serializable() -> None:
    """同一暂停事件只落库一次，且数据库字典可恢复为原事件类型。"""
    event = _pause_event()
    run_response = WorkflowRunOutput(
        run_id=event.run_id,
        session_id=event.session_id,
        events=[],
    )

    OrchestrationWorkflow._append_step_executor_paused_event_for_storage(
        run_response,
        event,
    )
    OrchestrationWorkflow._append_step_executor_paused_event_for_storage(
        run_response,
        event,
    )

    assert run_response.events == [event]
    serialized = run_response.to_dict()
    assert serialized["events"][-1]["event"] == "StepExecutorPaused"
    restored = WorkflowRunOutput.from_dict(serialized)
    assert isinstance(restored.events[-1], StepExecutorPausedEvent)


@pytest.mark.asyncio
async def test_initial_stream_adds_pause_event_to_workflow_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """首次运行的对象事件流应在 paused-session 保存前补齐事件列表。"""
    event = _pause_event()
    run_response = WorkflowRunOutput(
        run_id=event.run_id,
        session_id=event.session_id,
        events=[],
    )

    async def fake_parent_stream(self, *args, **kwargs):
        yield event

    async def fake_cleanup(self, *, session_id, run_id):
        return None

    monkeypatch.setattr(Workflow, "_aexecute_stream", fake_parent_stream)
    monkeypatch.setattr(
        OrchestrationWorkflow,
        "_cleanup_on_completion",
        fake_cleanup,
    )

    workflow = OrchestrationWorkflow()
    outputs = [
        item
        async for item in workflow._aexecute_stream(
            session_id=event.session_id,
            workflow_run_response=run_response,
            run_context=RunContext(
                run_id=event.run_id,
                session_id=event.session_id,
            ),
        )
    ]

    assert outputs[-1] is event
    assert any(item is event for item in outputs)
    assert run_response.events == [event]


@pytest.mark.asyncio
async def test_continue_stream_adds_repause_event_to_workflow_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """continue 后再次暂停也应补写同一 Workflow run 的事件列表。"""
    event = _pause_event()
    run_response = WorkflowRunOutput(
        run_id=event.run_id,
        session_id=event.session_id,
        events=[],
    )

    async def fake_parent_continue(self, **kwargs):
        async def source():
            yield event

        return source()

    monkeypatch.setattr(Workflow, "acontinue_run", fake_parent_continue)

    workflow = OrchestrationWorkflow()
    stream = await workflow.acontinue_run(
        run_response=run_response,
        session_id=event.session_id,
        step_requirements=[],
        stream=True,
        stream_events=True,
    )
    outputs = [item async for item in stream]

    assert outputs[-1] is event
    assert any(item is event for item in outputs)
    assert run_response.events == [event]
