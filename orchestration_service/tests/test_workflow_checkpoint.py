from __future__ import annotations

import asyncio
from copy import deepcopy
from dataclasses import replace
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from agno.models.message import Message
from agno.models.response import ToolExecution
from agno.run.agent import RunOutput
from agno.run.base import RunContext, RunStatus
from agno.session.agent import AgentSession
from schema.workflow_events import (
    WORKFLOW_CHECKPOINT_CREATED_CUSTOM_EVENT,
    WorkflowCheckpointCreatedEvent,
)
from utils.workflow_checkpoint import (
    CheckpointCaptureScope,
    CheckpointRestoreDescriptor,
    CheckpointSemanticStateV1,
    build_checkpoint_run,
    capture_semantic_state,
    checkpoint_capture_scope,
    checkpoint_event_key,
    iterate_with_checkpoint_capture_scope,
    overlay_checkpoint_state,
    validate_checkpoint_boundary,
)


def _semantic_state(result_text: str = "full result") -> dict:
    return {
        "task_toolkit_state": {
            "trace_id": "source-workflow-run",
            "plan_id": "plan-1",
            "plan_goal": "goal",
            "plan_steps": [
                {
                    "step_id": "step-1",
                    "description": "do work",
                    "agent_id": "worker-1",
                    "candidate_agent_ids": ["worker-1"],
                    "status": "succeeded",
                    "depends_on": [],
                }
            ],
            "step_results": {
                "step-1": {
                    "step_id": "step-1",
                    "agent_id": "worker-1",
                    "status": "succeeded",
                    "result_ref": "step-1",
                    "result_summary": "summary",
                    "result_text": result_text,
                }
            },
        }
    }


def test_capture_semantic_state_is_allowlist_and_deep_frozen():
    source = _semantic_state("x" * 1000)
    session_state = {
        **source,
        "_session_agents": {"worker-1": {"auth_token": "secret"}},
        "_eval_loop_iterations": object(),
    }
    captured = capture_semantic_state(session_state)
    source["task_toolkit_state"]["step_results"]["step-1"]["result_text"] = "changed"

    payload = captured.model_dump(mode="json")
    assert set(payload) == {"task_toolkit_state"}
    assert payload["task_toolkit_state"]["step_results"]["step-1"]["result_text"] == "x" * 1000
    assert "secret" not in captured.model_dump_json()


def test_capture_semantic_state_accepts_cancelled_step_status():
    """用户取消会把计划步骤就地标成 cancelled，checkpoint 必须接受该终态。

    回归：白名单漏掉 ``cancelled`` 时，取消过步骤的会话每次投影都 ValidationError，
    语义状态被整份丢弃，HITL/续跑恢复拿不到计划与步骤结果。
    """
    state = _semantic_state()
    state["task_toolkit_state"]["plan_steps"][0]["status"] = "cancelled"

    captured = capture_semantic_state(state)

    assert captured is not None
    assert captured.task_toolkit_state.plan_steps[0].status == "cancelled"


@pytest.mark.parametrize(
    "session_state",
    [
        None,
        {},
        {"task_toolkit_state": None},
        {"task_toolkit_state": {}},
    ],
)
def test_capture_semantic_state_returns_none_without_state(session_state):
    """没有可存的计划状态时返回 None（跳过语义快照），而不是抛校验错误。"""
    assert capture_semantic_state(session_state) is None


def test_capture_semantic_state_still_rejects_malformed_state():
    """状态形状非法（多余字段）仍要抛错，交由调用方告警。"""
    state = _semantic_state()
    state["task_toolkit_state"]["unexpected"] = True

    with pytest.raises(ValidationError):
        capture_semantic_state(state)


@pytest.mark.parametrize(
    "path,value",
    [
        ((), {**_semantic_state(), "unexpected": True}),
        (("task_toolkit_state",), {**_semantic_state()["task_toolkit_state"], "unexpected": True}),
    ],
)
def test_semantic_models_reject_extra_fields(path, value):
    payload = _semantic_state()
    if not path:
        payload = value
    else:
        payload[path[0]] = value
    with pytest.raises(ValidationError):
        CheckpointSemanticStateV1.model_validate(payload)


@pytest.mark.asyncio
async def test_build_run_and_overlay_use_exact_checkpoint_state():
    marker = Message(role="tool", content="tool result", tool_call_id="call-1")
    marker.checkpoint_status = "RUNNING"
    source = RunOutput(
        run_id="agent-source",
        session_id="session-1:loop",
        messages=[marker, Message(role="assistant", content="later answer")],
        status=RunStatus.completed,
    )
    descriptor = CheckpointRestoreDescriptor(
        workflow_id="workflow-1",
        workflow_session_id="session-1",
        source_workflow_run_id="workflow-source",
        source_agent_session_id="session-1:loop",
        source_agent_run_id="agent-source",
        source_message_index=1,
        target_workflow_run_id="workflow-target",
        target_agent_run_id="agent-target",
    )

    restored = await build_checkpoint_run(source, descriptor)
    assert restored.run_id == "agent-target"
    assert [message.content for message in restored.messages] == ["tool result"]
    assert restored.forked_from_run_id == "agent-source"
    assert restored.last_checkpoint_at_message_index is None
    assert source.status == RunStatus.completed

    shared = {
        "_session_agents": {"worker": {"auth_token": "current"}},
        "task_toolkit_state": deepcopy(_semantic_state()["task_toolkit_state"]),
        "_active_task_context": {"stale": True},
    }
    semantic = CheckpointSemanticStateV1.model_validate(_semantic_state("selected"))
    result = overlay_checkpoint_state(shared, semantic, "workflow-target")
    assert result is shared
    assert result["_session_agents"]["worker"]["auth_token"] == "current"
    assert result["task_toolkit_state"]["trace_id"] == "workflow-target"
    assert result["task_toolkit_state"]["step_results"]["step-1"]["result_text"] == "selected"
    assert "_active_task_context" not in result


def test_boundary_requires_real_marker():
    run = RunOutput(messages=[Message(role="assistant", content="plain")])
    with pytest.raises(ValueError, match="marker"):
        validate_checkpoint_boundary(run, 1)


@pytest.mark.asyncio
async def test_capture_scope_token_does_not_cross_stream_yield():
    agent = object()
    scope = CheckpointCaptureScope(
        workflow_id="workflow-1",
        workflow_session_id="session-1",
        workflow_run_id="workflow-run",
        agent_session_id="session-1:loop",
        agent_run_id="agent-run",
        step_name="loop_execute",
        main_agent=agent,
        repository=None,
        finalize_resolved_batch=True,
    )
    observed_finalizer_flags = []

    async def source():
        active_scope = checkpoint_capture_scope.get()
        assert active_scope is scope
        checkpoint_capture_scope.set(
            replace(active_scope, finalize_resolved_batch=False)
        )
        yield "first"
        active_scope = checkpoint_capture_scope.get()
        observed_finalizer_flags.append(active_scope.finalize_resolved_batch)
        yield "second"

    stream = iterate_with_checkpoint_capture_scope(source(), scope)
    assert await stream.__anext__() == "first"
    assert checkpoint_capture_scope.get() is None
    assert await stream.__anext__() == "second"
    assert observed_finalizer_flags == [False]
    assert checkpoint_capture_scope.get() is None

    # 模拟 Agno 在收到 RunOutput 后停止消费、由另一个 Task 关闭生成器。
    await asyncio.create_task(stream.aclose())
    assert checkpoint_capture_scope.get() is None


@pytest.mark.asyncio
async def test_capture_scope_yields_checkpoint_event_before_next_stream_event():
    scope = CheckpointCaptureScope(
        workflow_id="workflow-1",
        workflow_session_id="session-1",
        workflow_run_id="workflow-run",
        agent_session_id="session-1:loop",
        agent_run_id="agent-run",
        step_name="loop_execute",
        main_agent=object(),
        repository=None,
    )
    checkpoint_event = WorkflowCheckpointCreatedEvent(
        checkpoint_key=checkpoint_event_key("agent-run", 3),
        source_agent_session_id="session-1:loop",
        source_agent_run_id="agent-run",
        message_index=3,
        continue_from=3,
    )

    async def source():
        active_scope = checkpoint_capture_scope.get()
        active_scope.pending_events.append(checkpoint_event)
        yield "next-model-event"

    stream = iterate_with_checkpoint_capture_scope(source(), scope)
    assert await stream.__anext__() is checkpoint_event
    assert checkpoint_capture_scope.get() is None
    assert await stream.__anext__() == "next-model-event"
    assert checkpoint_capture_scope.get() is None


@pytest.mark.asyncio
async def test_capture_scope_flushes_checkpoint_event_when_source_stops():
    scope = CheckpointCaptureScope(
        workflow_id="workflow-1",
        workflow_session_id="session-1",
        workflow_run_id="workflow-run",
        agent_session_id="session-1:loop",
        agent_run_id="agent-run",
        step_name="loop_execute",
        main_agent=object(),
        repository=None,
    )
    checkpoint_event = WorkflowCheckpointCreatedEvent(
        checkpoint_key="agent-run:3",
        source_agent_run_id="agent-run",
        message_index=3,
        continue_from=3,
    )

    async def source():
        checkpoint_capture_scope.get().pending_events.append(checkpoint_event)
        if False:
            yield None

    stream = iterate_with_checkpoint_capture_scope(source(), scope)
    assert await stream.__anext__() is checkpoint_event
    with pytest.raises(StopAsyncIteration):
        await stream.__anext__()


def test_proxy_checkpoint_scope_uses_bound_workflow_id_when_context_omits_it():
    """HTTP background 的 RunContext 缺少 workflow_id 时仍使用所属 Workflow。"""
    from workflow.orchestration_workflow import OrchestrationWorkflow

    workflow = OrchestrationWorkflow()
    workflow.initialize_workflow()

    proxy = workflow._digital_worker_proxy_agent
    assert proxy is not None
    run_context = RunContext(
        run_id="workflow-run",
        session_id="session-1",
        workflow_id=None,
    )

    assert proxy._checkpoint_workflow_id(run_context) == workflow.id
    run_context.workflow_id = "context-workflow"
    assert proxy._checkpoint_workflow_id(run_context) == "context-workflow"


def test_checkpoint_event_restores_for_storage_and_deduplicates():
    from workflow.event_storage_filter import EventStorageFilterMixin

    generic_event = SimpleNamespace(
        event="CustomEvent",
        custom_event=WORKFLOW_CHECKPOINT_CREATED_CUSTOM_EVENT,
        created_at=123,
        workflow_id="workflow-1",
        workflow_name="Workflow",
        session_id="session-1",
        run_id="workflow-run",
        step_id="loop_execute",
        parent_step_id=None,
        checkpoint_key="agent-run:3",
        source_agent_session_id="session-1:loop",
        source_agent_run_id="agent-run",
        message_index=3,
        continue_from=3,
        checkpoint_status="RUNNING",
    )

    restored = EventStorageFilterMixin._prepare_events_for_storage(
        [generic_event, generic_event],
        set(),
    )

    assert len(restored) == 1
    assert isinstance(restored[0], WorkflowCheckpointCreatedEvent)
    assert restored[0].checkpoint_key == "agent-run:3"
    assert restored[0].to_dict()["message_index"] == 3


def test_checkpoint_event_history_roundtrip_keeps_anchor_fields():
    from agno.run.workflow import workflow_run_output_event_from_dict
    from agno_monkey_patch import _patch_agno_run_output_event_from_dict

    _patch_agno_run_output_event_from_dict()
    event = WorkflowCheckpointCreatedEvent(
        workflow_id="workflow-1",
        session_id="session-1",
        run_id="workflow-run",
        checkpoint_key="agent-run:3",
        source_agent_session_id="session-1:loop",
        source_agent_run_id="agent-run",
        message_index=3,
        continue_from=3,
        checkpoint_status="RUNNING",
    )

    restored = workflow_run_output_event_from_dict(event.to_dict())

    assert isinstance(restored, WorkflowCheckpointCreatedEvent)
    assert restored.to_dict()["checkpoint_key"] == "agent-run:3"
    assert restored.to_dict()["continue_from"] == 3


@pytest.mark.asyncio
async def test_agno_checkpoint_patch_writes_after_marker_and_skips_pending_hitl(monkeypatch):
    import agno.agent._response as response_module
    import agno.agent._run as run_module
    from agno_monkey_patch import _patch_agno_checkpoint_capture
    from utils.workflow_checkpoint import (
        CheckpointCaptureScope,
        checkpoint_capture_scope,
    )

    original_checkpoint = run_module.acheckpoint_run
    original_response_handler = response_module.ahandle_model_response_stream
    calls = []

    async def fake_checkpoint(agent, run_response, session, run_context=None):
        calls.append(run_response.run_id)
        if agent.checkpoint == "tool-batch":
            run_response.messages[-1].checkpoint_status = "RUNNING"
            run_response.messages[-1].checkpoint_created_at = 1

    async def fake_response_handler(*args, **kwargs):
        yield "model-event"

    monkeypatch.setattr(run_module, "acheckpoint_run", fake_checkpoint)
    monkeypatch.setattr(
        response_module,
        "ahandle_model_response_stream",
        fake_response_handler,
    )
    _patch_agno_checkpoint_capture()
    patched_checkpoint = run_module.acheckpoint_run
    patched_response_handler = response_module.ahandle_model_response_stream

    class LoopOrchestrationAgent:
        checkpoint = "tool-batch"
        store_history_messages = False

    class Repository:
        ready = True

        def __init__(self):
            self.rows = []

        async def insert(self, row):
            self.rows.append(row)
            return True

    agent = LoopOrchestrationAgent()
    repository = Repository()
    state = _semantic_state()
    state["_workflow_run_id"] = "workflow-run"
    context = RunContext(
        run_id="agent-run",
        session_id="session-1:loop",
        session_state=state,
    )
    session = AgentSession(session_id="session-1:loop")
    scope = CheckpointCaptureScope(
        workflow_id="workflow-1",
        workflow_session_id="session-1",
        workflow_run_id="workflow-run",
        agent_session_id="session-1:loop",
        agent_run_id="agent-run",
        step_name="loop_execute",
        main_agent=agent,
        repository=repository,
    )
    token = checkpoint_capture_scope.set(scope)
    try:
        run = RunOutput(
            run_id="agent-run",
            session_id="session-1:loop",
            messages=[
                Message(role="user", content="previous", from_history=True),
                Message(role="assistant", content="previous result", from_history=True),
                Message(
                    role="assistant",
                    tool_calls=[
                        {
                            "id": "call-1",
                            "type": "function",
                            "function": {"name": "task", "arguments": "{}"},
                        }
                    ],
                ),
                Message(role="tool", content="done", tool_call_id="call-1"),
            ],
        )
        await patched_checkpoint(agent, run, session, context)
        assert calls == ["agent-run"]
        assert run.messages[-1].checkpoint_status == "RUNNING"
        assert len(repository.rows) == 1
        assert repository.rows[0].message_index == 2
        assert len(scope.pending_events) == 1
        checkpoint_event = scope.pending_events[0]
        assert isinstance(checkpoint_event, WorkflowCheckpointCreatedEvent)
        assert checkpoint_event.checkpoint_key == "agent-run:2"
        assert checkpoint_event.source_agent_run_id == "agent-run"
        assert checkpoint_event.message_index == 2
        assert checkpoint_event.continue_from == 2
        assert checkpoint_event.checkpoint_status == "RUNNING"

        from agno.os.checkpoints import list_run_checkpoints
        from agno.utils.agent import scrub_history_messages_from_run_output

        stored_run = deepcopy(run)
        scrub_history_messages_from_run_output(stored_run)
        assert len(stored_run.messages) == 2
        assert [
            entry["message_index"] for entry in list_run_checkpoints(stored_run)
        ] == [repository.rows[0].message_index]
        validate_checkpoint_boundary(stored_run, repository.rows[0].message_index)

        finalizer_repository = Repository()
        finalizer_state = _semantic_state()
        finalizer_state["_workflow_run_id"] = "workflow-run-hitl"
        finalizer_context = RunContext(
            run_id="agent-run-hitl",
            session_id="session-1:loop",
            session_state=finalizer_state,
        )
        finalizer_scope = replace(
            scope,
            workflow_run_id="workflow-run-hitl",
            agent_run_id="agent-run-hitl",
            repository=finalizer_repository,
            finalize_resolved_batch=True,
            pending_events=[],
            emitted_checkpoint_keys=set(),
        )
        finalizer_run = RunOutput(
            run_id="agent-run-hitl",
            session_id="session-1:loop",
            messages=[],
        )
        finalizer_messages = SimpleNamespace(messages=deepcopy(run.messages))
        for message in finalizer_messages.messages:
            message.checkpoint_status = None
            message.checkpoint_created_at = None

        finalizer_token = checkpoint_capture_scope.set(finalizer_scope)
        try:
            events = [
                event
                async for event in patched_response_handler(
                    agent,
                    session,
                    finalizer_run,
                    finalizer_messages,
                    run_context=finalizer_context,
                )
            ]
        finally:
            checkpoint_capture_scope.reset(finalizer_token)

        assert events == ["model-event"]
        assert len(finalizer_repository.rows) == 1
        assert finalizer_repository.rows[0].message_index == 2
        assert len(finalizer_scope.pending_events) == 1
        finalizer_event = finalizer_scope.pending_events[0]
        assert finalizer_event.checkpoint_key == "agent-run-hitl:2"
        assert finalizer_event.message_index == 2
        assert finalizer_event.continue_from == 2
        assert finalizer_event.checkpoint_status == "RUNNING"

        run.tools = [
            ToolExecution(
                tool_call_id="call-2",
                tool_name="ask",
                requires_user_input=True,
            )
        ]
        await patched_checkpoint(agent, run, session, context)
        assert calls == ["agent-run", "agent-run-hitl", "agent-run"]
        assert len(repository.rows) == 1
        assert len(scope.pending_events) == 1

        agent.checkpoint = None
        run.tools = []
        run.messages.append(Message(role="tool", content="without marker"))
        await patched_checkpoint(agent, run, session, context)
        assert calls == ["agent-run", "agent-run-hitl", "agent-run", "agent-run"]
        assert len(repository.rows) == 1
        assert len(scope.pending_events) == 1
    finally:
        checkpoint_capture_scope.reset(token)
        run_module.acheckpoint_run = original_checkpoint
        response_module.ahandle_model_response_stream = original_response_handler
