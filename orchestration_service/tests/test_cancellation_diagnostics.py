"""取消原因和日志应反映可观测状态，不把所有运行取消都描述为 HITL。"""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from agno.run.base import RunStatus
from agno.run.workflow import WorkflowRunOutput

import workflow.cancellation_lifecycle as diagnostics
import workflow.orchestration_workflow as workflow_module
from digital_worker.hitl.registry import HitlStoreUnavailable
from utils.cancel_user_context import bind_cancel_reason


@pytest.mark.parametrize("status", [
    "pending", "paused", "running", "completed", "cancelled", "error", "unknown",
])
@pytest.mark.parametrize("source", ["user_cancelled", "hitl_timeout", "owner_lost"])
def test_request_finalization_depends_only_on_status_and_source(status, source):
    """请求收口策略不依赖展示文案，也不能覆盖任何已有终态。"""
    state = diagnostics.WorkflowCancellationState(
        observed_status=status, phase="unknown", source=source,
        reason="hitl timeout while paused",
    )
    assert state.should_finalize == (
        status in {"pending", "paused"}
        or (status == "running" and source in {"hitl_timeout", "owner_lost"})
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status,pending,phase,suffix",
    [
        (RunStatus.running, [], "running", " during execution"),
        ("RUNNING", [], "running", " during execution"),
        (
            RunStatus.running, ["hitl-1"], "remote_hitl_wait",
            " while waiting for remote HITL response",
        ),
        (RunStatus.paused, [], "workflow_paused", " while paused"),
        (RunStatus.pending, [], "pending", " before execution started"),
        (None, [], "unknown", ""),
    ],
)
async def test_describe_cancel_state(monkeypatch, status, pending, phase, suffix):
    """枚举和旧字符串状态采用相同规则，只有观察到待处理记录才描述远程人工等待。"""
    query = AsyncMock(return_value=pending)
    monkeypatch.setattr(diagnostics, "get_hitl_registry", lambda: SimpleNamespace(
        list_pending_by_workflow=query,
        load_pending=AsyncMock(return_value=SimpleNamespace(signal_state="waiting")),
    ))
    response = SimpleNamespace(status=status)
    with bind_cancel_reason("user alice cancelled", source="user_cancelled"):
        result = await diagnostics.describe_workflow_cancellation(response, "run-1")
    assert result.phase == phase
    assert result.reason == "Workflow cancelled by user" + suffix
    assert result.source == "user_cancelled"
    assert response.status == status
    if result.observed_status == "running":
        query.assert_awaited_once_with("run-1")
    else:
        query.assert_not_awaited()


@pytest.mark.asyncio
async def test_unavailable_wait_state_is_not_reported_as_hitl(monkeypatch):
    """存储故障只标记等待状态未知，取消诊断仍可返回。"""
    warning = MagicMock()
    monkeypatch.setattr(diagnostics, "log_warning", warning)
    monkeypatch.setattr(diagnostics, "get_hitl_registry", lambda: SimpleNamespace(
        list_pending_by_workflow=AsyncMock(side_effect=HitlStoreUnavailable("offline")),
    ))
    result = await diagnostics.describe_workflow_cancellation(
        SimpleNamespace(status=RunStatus.running), "run-offline",
    )
    assert result.phase == "running_wait_unknown"
    assert result.reason == "Workflow cancelled during execution"
    warning.assert_called_once()
    assert "run-offline" in warning.call_args.args[0]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "signal_state,phase",
    [
        ("consumed", "running"),
        (None, "running"),
        ("unrecognized", "running_wait_unknown"),
        ("cancel_queued", "remote_hitl_wait"),
    ],
)
async def test_pending_index_does_not_always_mean_hitl_wait(monkeypatch, signal_state, phase):
    """已领取续跑、已清理及未知状态不能仅凭索引存在就被描述为人工等待。"""
    snapshot = (
        SimpleNamespace(signal_state=signal_state) if signal_state is not None else None
    )
    monkeypatch.setattr(diagnostics, "get_hitl_registry", lambda: SimpleNamespace(
        list_pending_by_workflow=AsyncMock(return_value=["hitl-1"]),
        load_pending=AsyncMock(return_value=snapshot),
    ))
    result = await diagnostics.describe_workflow_cancellation(
        SimpleNamespace(status=RunStatus.running), "run-1",
    )
    assert result.phase == phase
    assert ("HITL" in result.reason) == (phase == "remote_hitl_wait")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "source,reason",
    [
        ("cancelled", "Workflow cancelled during execution"),
        ("hitl_timeout", "Workflow cancelled due to HITL timeout during execution"),
        ("owner_lost", "Workflow cancelled because the owner was lost during execution"),
    ],
)
async def test_cancel_source_does_not_parse_legacy_reason(monkeypatch, source, reason):
    """来源只认结构化字段，不把旧调用方的默认展示文案当成人工等待事实。"""
    monkeypatch.setattr(diagnostics, "get_hitl_registry", lambda: SimpleNamespace(
        list_pending_by_workflow=AsyncMock(return_value=[]),
    ))
    with bind_cancel_reason("hitl timeout", source=source):
        result = await diagnostics.describe_workflow_cancellation(
            SimpleNamespace(status=RunStatus.running), "run-1",
        )
    assert result.phase == "running"
    assert result.reason == reason
    assert result.source == source


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status,pending,phase,reason",
    [
        (
            RunStatus.running, [], "running",
            "Workflow cancelled by user during execution",
        ),
        (
            RunStatus.running, ["hitl-1"], "remote_hitl_wait",
            "Workflow cancelled by user while waiting for remote HITL response",
        ),
        (
            RunStatus.paused, [], "workflow_paused",
            "Workflow cancelled by user while paused",
        ),
    ],
)
async def test_cancel_event_and_log_share_observed_state(
    monkeypatch, status, pending, phase, reason,
):
    """事件原因与日志使用同一份取消前诊断，不读取改写后的 cancelled 状态。"""
    response = WorkflowRunOutput(
        run_id="run-log", session_id="session-log", status=status, events=[],
    )

    async def list_pending(run_id):
        assert response.status == status
        return pending

    monkeypatch.setattr(diagnostics, "get_hitl_registry", lambda: SimpleNamespace(
        list_pending_by_workflow=list_pending,
        load_pending=AsyncMock(return_value=SimpleNamespace(signal_state="waiting")),
    ))
    logger = MagicMock()
    stream = SimpleNamespace(add_event=AsyncMock())
    monkeypatch.setattr(workflow_module, "log_info", logger)
    monkeypatch.setattr(workflow_module, "get_run_event_stream", lambda: stream)
    monkeypatch.setattr(workflow_module, "acomplete_run", AsyncMock())
    workflow = workflow_module.OrchestrationWorkflow.__new__(
        workflow_module.OrchestrationWorkflow,
    )
    workflow.id, workflow.name, workflow.db = "workflow", "workflow", None
    with bind_cancel_reason("user alice cancelled", source="user_cancelled"):
        await workflow._advance_paused_run_to_cancelled(response, "run-log")
    if status == RunStatus.paused:
        assert response.status == RunStatus.cancelled
        assert response.events[-1].reason == reason
        stream.add_event.assert_awaited_once_with("run-log", response.events[-1])
    else:
        assert response.status == status
        assert response.events == []
        stream.add_event.assert_not_awaited()
    message = logger.call_args.args[0]
    target = "cancelled" if status == RunStatus.paused else "cancel_requested"
    assert f"state_transition={status.value.lower()}->{target}" in message
    assert f"phase={phase}" in message
    assert "cancel_source=user_cancelled" in message
    assert "run_id=run-log session_id=session-log" in message
    assert f"reason={reason!r}" in message
